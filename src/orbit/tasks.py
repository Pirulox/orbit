"""Task creation, claims and completion.

Every operation is one short transaction. Those that change which tasks exist,
are ready or are owned take a global lock, so they run one at a time
(docs/design/0001-coordination-model.md, section 7). Heartbeats do not need it.

Times are compared with ``clock_timestamp()``: ``now()`` is fixed when the
transaction starts, which may be long before it obtains the lock.
"""

import asyncio
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection, IsolationLevel
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

# Arbitrary constant identifying the scheduler lock.
_SCHEDULER_LOCK_ID = 7_024_801_002

DEFAULT_LEASE = timedelta(seconds=60)


class UnknownTaskError(Exception):
    """A task id does not exist."""


class DuplicateTaskError(Exception):
    """An unfinished task already has this dedup_key."""

    def __init__(self, dedup_key: str, existing_id: UUID) -> None:
        super().__init__(f"unfinished task {existing_id} has dedup_key {dedup_key!r}")
        self.existing_id = existing_id


class LeaseLostError(Exception):
    """The claim is no longer current: its work must stop."""


@dataclass(frozen=True)
class Task:
    id: UUID
    agent_type: str
    payload: Any
    state: str
    state_reason: str | None
    result: Any
    priority: int
    dedup_key: str | None
    attempts: int
    max_attempts: int
    created_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class Claim:
    """Temporary ownership of a task by one worker."""

    task_id: UUID
    agent_type: str
    payload: Any
    attempt: int
    fencing_token: int


class TaskStore:
    """Access to tasks over one database connection.

    Can be shared by coroutines of the same event loop; operations then run
    one after another.
    """

    def __init__(self, conn: AsyncConnection, lease: timedelta) -> None:
        self._conn = conn
        self._lease = lease
        self._mutex = asyncio.Lock()

    @classmethod
    @asynccontextmanager
    async def connect(
        cls, database_url: str, *, lease: timedelta = DEFAULT_LEASE
    ) -> AsyncIterator["TaskStore"]:
        if lease <= timedelta(0):
            raise ValueError("lease must be positive")
        async with await AsyncConnection.connect(database_url, autocommit=True) as conn:
            # Each statement must see what was committed before it, in
            # particular while this transaction was waiting for the lock.
            await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)
            yield cls(conn, lease)

    async def create(
        self,
        agent_type: str,
        payload: Any = None,
        *,
        depends_on: Collection[UUID] = (),
        priority: int = 0,
        dedup_key: str | None = None,
        max_attempts: int = 3,
    ) -> Task:
        """Create a task that becomes ready once its dependencies succeed.

        Dependencies must already exist and cannot be added later, which makes
        cycles impossible. If one has already failed or been cancelled, the
        task is created as cancelled, as if it had failed a moment later.
        """
        dependencies = list(set(depends_on))
        async with self._scheduler_transaction():
            if dedup_key is not None:
                existing = await self._fetch(
                    "SELECT id FROM tasks WHERE dedup_key = %s"
                    " AND state NOT IN ('succeeded', 'failed', 'cancelled')",
                    (dedup_key,),
                )
                if existing:
                    raise DuplicateTaskError(dedup_key, existing[0][0])

            states = dict(
                await self._fetch(
                    "SELECT id, state FROM tasks WHERE id = ANY(%s)", (dependencies,)
                )
            )
            for dependency in dependencies:
                if dependency not in states:
                    raise UnknownTaskError(f"dependency {dependency} does not exist")

            state, reason = "ready", None
            for dependency, dependency_state in states.items():
                if dependency_state in ("failed", "cancelled"):
                    state = "cancelled"
                    reason = f"dependency {dependency} {dependency_state}"
                    break
                if dependency_state != "succeeded":
                    state = "pending"

            [(task_id,)] = await self._fetch(
                """
                INSERT INTO tasks (agent_type, payload, state, state_reason,
                                   priority, dedup_key, max_attempts, finished_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s,
                        CASE WHEN %s THEN clock_timestamp() END)
                RETURNING id
                """,
                (
                    agent_type,
                    Jsonb({} if payload is None else payload),
                    state,
                    reason,
                    priority,
                    dedup_key,
                    max_attempts,
                    state == "cancelled",
                ),
            )
            await self._conn.execute(
                "INSERT INTO task_dependencies (task_id, depends_on_id)"
                " SELECT %s, unnest(%s::uuid[])",
                (task_id, dependencies),
            )
            await self._record([task_id], "task.created", {"state": state})
            if state == "cancelled":
                await self._record([task_id], "task.cancelled", {"reason": reason})
            return await self._get(task_id)

    async def get(self, task_id: UUID) -> Task:
        async with self._mutex:
            return await self._get(task_id)

    async def claim(self, worker_id: str, agent_types: Sequence[str]) -> Claim | None:
        """Take the next ready task for these agent types, if there is one.

        Higher priority goes first, then the oldest task.
        """
        if not worker_id:
            raise ValueError("worker_id must not be empty")
        async with self._scheduler_transaction():
            rows = await self._fetch(
                """
                UPDATE tasks
                SET state = 'running',
                    state_reason = NULL,
                    lease_owner = %s,
                    lease_expires_at = clock_timestamp() + %s,
                    fencing_token = fencing_token + 1,
                    attempts = attempts + 1
                WHERE id = (
                    SELECT id FROM tasks
                    WHERE state = 'ready'
                      AND agent_type = ANY(%s)
                      AND available_at <= clock_timestamp()
                    ORDER BY priority DESC, created_at, id
                    LIMIT 1
                )
                RETURNING id, agent_type, payload, attempts, fencing_token
                """,
                (worker_id, self._lease, list(agent_types)),
            )
            if not rows:
                return None
            claim = Claim(*rows[0])
            await self._record(
                [claim.task_id],
                "task.claimed",
                {"worker": worker_id, "fencing_token": claim.fencing_token},
            )
            return claim

    async def heartbeat(self, claim: Claim) -> None:
        """Renew the lease. An expired lease cannot be renewed."""
        async with self._mutex:
            rows = await self._fetch(
                """
                UPDATE tasks SET lease_expires_at = clock_timestamp() + %s
                WHERE id = %s AND fencing_token = %s AND state = 'running'
                  AND lease_expires_at > clock_timestamp()
                RETURNING id
                """,
                (self._lease, claim.task_id, claim.fencing_token),
            )
        if not rows:
            raise _lease_lost(claim)

    async def succeed(self, claim: Claim, result: Any = None) -> None:
        """Finish the task and make ready the tasks that were waiting for it."""
        async with self._scheduler_transaction():
            await self._finish(claim, "succeeded", None, result)
            promoted = await self._fetch(
                """
                UPDATE tasks t SET state = 'ready'
                WHERE t.state = 'pending'
                  AND t.id IN (SELECT task_id FROM task_dependencies
                               WHERE depends_on_id = %s)
                  AND NOT EXISTS (
                      SELECT FROM task_dependencies d
                      JOIN tasks needed ON needed.id = d.depends_on_id
                      WHERE d.task_id = t.id AND needed.state <> 'succeeded')
                RETURNING t.id
                """,
                (claim.task_id,),
            )
            await self._record([row[0] for row in promoted], "task.ready", {})

    async def fail(self, claim: Claim, reason: str) -> None:
        """Fail the task permanently and cancel everything that depends on it."""
        async with self._scheduler_transaction():
            await self._finish(claim, "failed", reason, None)
            cancel_reason = f"dependency {claim.task_id} failed"
            cancelled = await self._fetch(
                """
                WITH RECURSIVE dependents AS (
                    SELECT task_id FROM task_dependencies WHERE depends_on_id = %s
                    UNION
                    SELECT d.task_id FROM task_dependencies d
                    JOIN dependents ON d.depends_on_id = dependents.task_id
                )
                UPDATE tasks
                SET state = 'cancelled', state_reason = %s,
                    finished_at = clock_timestamp()
                WHERE state = 'pending' AND id IN (SELECT task_id FROM dependents)
                RETURNING id
                """,
                (claim.task_id, cancel_reason),
            )
            await self._record(
                [row[0] for row in cancelled],
                "task.cancelled",
                {"reason": cancel_reason},
            )

    async def _finish(
        self, claim: Claim, state: str, reason: str | None, result: Any
    ) -> None:
        rows = await self._fetch(
            """
            UPDATE tasks
            SET state = %s, state_reason = %s, result = %s,
                finished_at = clock_timestamp(),
                lease_owner = NULL, lease_expires_at = NULL
            WHERE id = %s AND fencing_token = %s AND state = 'running'
              AND lease_expires_at > clock_timestamp()
            RETURNING id
            """,
            (
                state,
                reason,
                None if result is None else Jsonb(result),
                claim.task_id,
                claim.fencing_token,
            ),
        )
        if not rows:
            raise _lease_lost(claim)
        payload: dict[str, Any] = {"fencing_token": claim.fencing_token}
        if reason is not None:
            payload["reason"] = reason
        await self._record([claim.task_id], f"task.{state}", payload)

    @asynccontextmanager
    async def _scheduler_transaction(self) -> AsyncIterator[None]:
        async with self._mutex, self._conn.transaction():
            await self._conn.execute(
                "SELECT pg_advisory_xact_lock(%s)", (_SCHEDULER_LOCK_ID,)
            )
            yield

    async def _get(self, task_id: UUID) -> Task:
        async with self._conn.cursor(row_factory=class_row(Task)) as cursor:
            await cursor.execute(
                """
                SELECT id, agent_type, payload, state, state_reason, result, priority,
                       dedup_key, attempts, max_attempts, created_at, finished_at
                FROM tasks WHERE id = %s
                """,
                (task_id,),
            )
            task = await cursor.fetchone()
        if task is None:
            raise UnknownTaskError(f"task {task_id} does not exist")
        return task

    async def _fetch(self, query: str, params: Sequence[Any]) -> list[tuple]:
        cursor = await self._conn.execute(query, params)
        return await cursor.fetchall()

    async def _record(
        self, task_ids: list[UUID], event_type: str, payload: dict[str, Any]
    ) -> None:
        await self._conn.execute(
            "INSERT INTO events (task_id, type, payload)"
            " SELECT id, %s, %s FROM unnest(%s::uuid[]) AS id",
            (event_type, Jsonb(payload), task_ids),
        )


def _lease_lost(claim: Claim) -> LeaseLostError:
    return LeaseLostError(
        f"claim {claim.fencing_token} on task {claim.task_id} is no longer current"
    )
