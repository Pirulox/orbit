"""Task creation, claims, completion and the journal of steps.

Every operation is one short transaction. Those that change which tasks exist,
are ready or are owned take a global lock, so they run one at a time
(docs/design/0001-coordination-model.md, section 7). Heartbeats do not need it.

Times are compared with ``clock_timestamp()``: ``now()`` is fixed when the
transaction starts, which may be long before it obtains the lock.
"""

import asyncio
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import UUID

from psycopg import AsyncConnection, IsolationLevel
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

# Arbitrary constant identifying the scheduler lock.
_SCHEDULER_LOCK_ID = 7_024_801_002

DEFAULT_LEASE = timedelta(seconds=60)
DEFAULT_RESERVE_AFTER = timedelta(seconds=60)
# Before the second attempt. It doubles with each one, up to the maximum.
DEFAULT_RETRY_DELAY = timedelta(seconds=1)
MAX_RETRY_DELAY = timedelta(minutes=5)

# How long a lease outlives the timeout of a call, to stop it and record it.
_CALL_MARGIN = timedelta(seconds=5)

type LockMode = Literal["shared", "exclusive"]
type ReviewDecision = Literal["happened", "not_happened", "fail"]
type ToolClass = Literal["read_only", "idempotent", "unsafe"]

_STEP_COLUMNS = """
    sequence, tool, tool_class, input, idempotency_key, status, result, error
"""

# Tasks `t` that a worker could take if their resources were free.
_CLAIMABLE = """
    t.state = 'ready' AND t.available_at <= %(now)s
    AND t.agent_type = ANY(%(agent_types)s)
"""

# Tasks that prevent task `t` from starting: those holding a conflicting lock,
# and those with a conflicting reservation older than t's own wait. Ordering
# reservations by age means that two tasks can never block each other. A task
# being retried still has its locks, so nothing prevents it from starting.
_BLOCKERS = """
    SELECT held.task_id
    FROM task_resources wanted
    JOIN resource_locks held
      ON resource_keys_overlap(wanted.resource_key, held.resource_key)
     AND 'exclusive' IN (wanted.mode, held.mode)
    WHERE wanted.task_id = t.id AND held.task_id <> t.id
    UNION
    SELECT other.id
    FROM task_resources wanted
    JOIN task_resources reserved
      ON resource_keys_overlap(wanted.resource_key, reserved.resource_key)
     AND 'exclusive' IN (wanted.mode, reserved.mode)
    JOIN tasks other ON other.id = reserved.task_id
    WHERE wanted.task_id = t.id
      AND other.id <> t.id
      AND other.state = 'ready'
      AND other.available_at <= %(now)s
      AND other.blocked_since <= %(now)s - %(reserve_after)s
      AND (t.blocked_since IS NULL
           OR (other.blocked_since, other.id) < (t.blocked_since, t.id))
      AND NOT EXISTS (SELECT FROM resource_locks own WHERE own.task_id = t.id)
"""


class UnknownTaskError(Exception):
    """A task id does not exist."""


class DuplicateTaskError(Exception):
    """An unfinished task already has this dedup_key."""

    def __init__(self, dedup_key: str, existing_id: UUID) -> None:
        super().__init__(f"unfinished task {existing_id} has dedup_key {dedup_key!r}")
        self.existing_id = existing_id


class LeaseLostError(Exception):
    """The claim is no longer current: its work must stop."""


class ResourceNotLockedError(Exception):
    """A call needs a resource that its task did not declare."""


class NotInReviewError(Exception):
    """Only tasks in the needs_review state can be resolved."""


class UnresolvedStepError(Exception):
    """An earlier call may or may not have taken effect."""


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
    lease_owner: str | None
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


@dataclass(frozen=True)
class Step:
    """One tool call in the journal of a task."""

    sequence: int
    tool: str
    tool_class: ToolClass
    input: dict[str, Any]
    idempotency_key: str
    status: Literal["started", "completed"]
    result: Any
    error: str | None


@dataclass(frozen=True)
class Event:
    type: str
    payload: dict[str, Any]
    created_at: datetime


class TaskStore:
    """Access to tasks over one database connection.

    Can be shared by coroutines of the same event loop; operations then run
    one after another.
    """

    def __init__(
        self,
        conn: AsyncConnection,
        lease: timedelta,
        reserve_after: timedelta,
        retry_delay: timedelta,
    ) -> None:
        self._conn = conn
        self._lease = lease
        self._retry_delay = retry_delay
        self._reserve_after = reserve_after
        self._mutex = asyncio.Lock()

    @classmethod
    @asynccontextmanager
    async def connect(
        cls,
        database_url: str,
        *,
        lease: timedelta = DEFAULT_LEASE,
        reserve_after: timedelta = DEFAULT_RESERVE_AFTER,
        retry_delay: timedelta = DEFAULT_RETRY_DELAY,
    ) -> AsyncIterator["TaskStore"]:
        """Open a store.

        ``reserve_after`` is how long a task can be held back by others before
        conflicting tasks stop overtaking it. Use one value for all workers.
        """
        if lease <= timedelta(0):
            raise ValueError("lease must be positive")
        if reserve_after < timedelta(0):
            raise ValueError("reserve_after must not be negative")
        if retry_delay < timedelta(0):
            raise ValueError("retry_delay must not be negative")
        async with await AsyncConnection.connect(database_url, autocommit=True) as conn:
            # Each statement must see what was committed before it, in
            # particular while this transaction was waiting for the lock.
            await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)
            yield cls(conn, lease, reserve_after, retry_delay)

    @property
    def lease(self) -> timedelta:
        return self._lease

    async def create(
        self,
        agent_type: str,
        payload: Any = None,
        *,
        depends_on: Collection[UUID] = (),
        resources: Mapping[str, LockMode] | None = None,
        priority: int = 0,
        dedup_key: str | None = None,
        max_attempts: int = 3,
    ) -> Task:
        """Create a task that becomes ready once its dependencies succeed.

        Dependencies must already exist and cannot be added later, which makes
        cycles impossible. If one has already failed or been cancelled, the
        task is created as cancelled, as if it had failed a moment later.

        ``resources`` maps each key the task will use to "shared" (read) or
        "exclusive" (write). Keys are hierarchical: locking "repo:orbit/src"
        also covers "repo:orbit/src/api". They are compared as plain text, so
        callers must always spell the same resource in the same way.
        """
        dependencies = list(set(depends_on))
        resources = dict(resources or {})
        _check_resources(resources)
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
            await self._conn.execute(
                "INSERT INTO task_resources (task_id, resource_key, mode)"
                " SELECT %s, * FROM unnest(%s::text[], %s::text[])",
                (task_id, list(resources), list(resources.values())),
            )
            await self._record([task_id], "task.created", {"state": state})
            if state == "cancelled":
                await self._record([task_id], "task.cancelled", {"reason": reason})
            return await self._get(task_id)

    async def get(self, task_id: UUID) -> Task:
        async with self._mutex:
            return await self._get(task_id)

    async def list_tasks(self, *, state: str | None = None, limit: int = 50) -> list[Task]:
        """The newest tasks, optionally only those in one state."""
        async with self._mutex, self._conn.transaction():
            rows = await self._fetch(
                "SELECT id FROM tasks WHERE %s::text IS NULL OR state = %s"
                " ORDER BY created_at DESC, id LIMIT %s",
                (state, state, limit),
            )
            return [await self._get(row[0]) for row in rows]

    async def events(self, task_id: UUID) -> list[Event]:
        """The history of a task, oldest first."""
        async with (
            self._mutex,
            self._conn.cursor(row_factory=class_row(Event)) as cursor,
        ):
            await cursor.execute(
                "SELECT type, payload, created_at FROM events"
                " WHERE task_id = %s ORDER BY id",
                (task_id,),
            )
            return await cursor.fetchall()

    async def blocked_by(self, task_id: UUID) -> list[UUID]:
        """Tasks whose locks or reservations keep this ready task from starting."""
        async with self._mutex, self._conn.transaction():
            if (await self._get(task_id)).state != "ready":
                return []
            [(now,)] = await self._fetch("SELECT clock_timestamp()", ())
            rows = await self._fetch(
                f"SELECT blocker.task_id FROM tasks t"
                f" CROSS JOIN LATERAL ({_BLOCKERS}) AS blocker"
                f" WHERE t.id = %(task_id)s ORDER BY 1",
                {"task_id": task_id, "now": now, "reserve_after": self._reserve_after},
            )
            return [row[0] for row in rows]

    async def claim(self, worker_id: str, agent_types: Sequence[str]) -> Claim | None:
        """Take the next ready task for these agent types, if there is one.

        Tasks whose resources are in use are skipped. Otherwise, retries that
        still hold locks go first, then reservations, then higher priority, then
        the oldest task. The task's resources
        are locked until it finishes.
        """
        if not worker_id:
            raise ValueError("worker_id must not be empty")
        async with self._scheduler_transaction():
            [(now,)] = await self._fetch("SELECT clock_timestamp()", ())
            params = {
                "now": now,
                "reserve_after": self._reserve_after,
                "agent_types": list(agent_types),
                "worker": worker_id,
                "lease": self._lease,
            }
            # Only tasks that a worker wanted to take start waiting for a
            # reservation. Otherwise, a task for an agent type that nobody
            # runs would end up blocking its resources.
            newly_blocked = await self._fetch(
                f"""
                UPDATE tasks t SET blocked_since = %(now)s
                WHERE {_CLAIMABLE} AND t.blocked_since IS NULL
                  AND EXISTS ({_BLOCKERS})
                RETURNING t.id
                """,
                params,
            )
            await self._record([row[0] for row in newly_blocked], "task.blocked", {})
            rows = await self._fetch(
                f"""
                UPDATE tasks
                SET state = 'running',
                    state_reason = NULL,
                    blocked_since = NULL,
                    lease_owner = %(worker)s,
                    lease_expires_at = %(now)s + %(lease)s,
                    fencing_token = fencing_token + 1,
                    attempts = attempts + 1
                WHERE id = (
                    SELECT t.id FROM tasks t
                    WHERE {_CLAIMABLE} AND NOT EXISTS ({_BLOCKERS})
                    ORDER BY
                        EXISTS (SELECT FROM resource_locks own
                                WHERE own.task_id = t.id) DESC,
                        CASE WHEN t.blocked_since <= %(now)s - %(reserve_after)s
                             THEN t.blocked_since END NULLS LAST,
                        t.priority DESC, t.created_at, t.id
                    LIMIT 1
                )
                RETURNING id, agent_type, payload, attempts, fencing_token
                """,
                params,
            )
            if not rows:
                return None
            await self._conn.execute(
                "INSERT INTO resource_locks (task_id, resource_key, mode)"
                " SELECT task_id, resource_key, mode FROM task_resources"
                " WHERE task_id = %s ON CONFLICT DO NOTHING",
                (rows[0][0],),
            )
            claim = Claim(*rows[0])
            await self._record(
                [claim.task_id],
                "task.claimed",
                {"worker": worker_id, "fencing_token": claim.fencing_token},
            )
            return claim

    async def heartbeat(self, claim: Claim) -> None:
        """Renew the lease, never shortening it. An expired one cannot be renewed."""
        async with self._mutex:
            rows = await self._fetch(
                """
                UPDATE tasks
                SET lease_expires_at =
                    greatest(lease_expires_at, clock_timestamp() + %s)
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

    async def retry(self, claim: Claim, reason: str) -> None:
        """Give up this attempt. What happens next depends on its journal.

        The task is queued again after a delay, fails if it has no attempts
        left, or needs a review if it left effects in doubt.
        """
        async with self._scheduler_transaction():
            await self._lock_owned_task(claim)
            await self._end_attempt(claim.task_id, reason)

    async def recover_expired(self) -> list[UUID]:
        """End the attempts whose lease expired, as ``retry`` would.

        Any worker can call this at any time.
        """
        async with self._scheduler_transaction():
            rows = await self._fetch(
                "SELECT id FROM tasks WHERE state = 'running'"
                " AND lease_expires_at <= clock_timestamp()"
                " ORDER BY id FOR UPDATE",
                (),
            )
            for (task_id,) in rows:
                await self._end_attempt(task_id, "lease expired")
            return [row[0] for row in rows]

    async def cancel(self, task_id: UUID, reason: str = "cancelled") -> Task:
        """Cancel a task and everything that depends on it.

        A running worker loses its lease at once. If a call may have had
        effects that were not recorded, the task needs a review first, and is
        cancelled when it is resolved. Finished tasks are not changed.
        """
        async with self._scheduler_transaction():
            # Waits for any call that is being started or recorded.
            await self._fetch("SELECT FROM tasks WHERE id = %s FOR UPDATE", (task_id,))
            task = await self._get(task_id)
            if task.finished_at is not None:
                return task
            await self._conn.execute(
                "UPDATE tasks SET cancel_requested = true WHERE id = %s", (task_id,)
            )
            if await self._effects_in_doubt(task_id):
                if task.state != "needs_review":
                    await self._send_to_review(task_id, reason)
            else:
                await self._close(task_id, "cancelled", reason)
            return await self._get(task_id)

    async def resolve_review(
        self,
        task_id: UUID,
        decision: ReviewDecision,
        *,
        result: Any = None,
        note: str = "",
    ) -> Task:
        """Record what a person found out about a call with unknown outcome.

        - "happened": it took effect. The agent continues with ``result``.
        - "not_happened": it did not. The agent sees a failed call, and can
          try again.
        - "fail": give up. The task fails and releases its resources.
        """
        if decision not in ("happened", "not_happened", "fail"):
            raise ValueError(f"invalid decision: {decision!r}")
        async with self._scheduler_transaction():
            rows = await self._fetch(
                "SELECT state, cancel_requested FROM tasks WHERE id = %s", (task_id,)
            )
            if not rows:
                raise UnknownTaskError(f"task {task_id} does not exist")
            [(state, cancel_requested)] = rows
            if state != "needs_review":
                raise NotInReviewError(f"task {task_id} is {state}")
            await self._record(
                [task_id], "task.reviewed", {"decision": decision, "note": note}
            )
            if decision == "fail":
                await self._close(task_id, "failed", note or "rejected in review")
                return await self._get(task_id)

            happened = decision == "happened"
            await self._conn.execute(
                "UPDATE steps SET status = 'completed', result = %s, error = %s,"
                " completed_at = clock_timestamp()"
                " WHERE task_id = %s AND status = 'started'",
                (
                    Jsonb(result) if happened and result is not None else None,
                    None if happened else "a review found that it did not take effect",
                    task_id,
                ),
            )
            if cancel_requested:
                await self._close(task_id, "cancelled", "cancelled after review")
            else:
                # A person decided to continue, so allow at least one attempt.
                await self._conn.execute(
                    "UPDATE tasks SET state = 'ready', state_reason = NULL,"
                    " available_at = clock_timestamp(),"
                    " max_attempts = greatest(max_attempts, attempts + 1)"
                    " WHERE id = %s",
                    (task_id,),
                )
                await self._record([task_id], "task.ready", {})
            return await self._get(task_id)

    async def steps(self, task_id: UUID) -> list[Step]:
        async with (
            self._mutex,
            self._conn.cursor(row_factory=class_row(Step)) as cursor,
        ):
            await cursor.execute(
                f"SELECT {_STEP_COLUMNS} FROM steps WHERE task_id = %s ORDER BY sequence",
                (task_id,),
            )
            return await cursor.fetchall()

    async def start_step(
        self,
        claim: Claim,
        *,
        tool: str,
        tool_class: ToolClass,
        input: dict[str, Any],
        resources: Mapping[str, LockMode],
        timeout: timedelta,
    ) -> Step:
        """Authorize a call and record that it is about to run.

        The lease is extended to outlast the timeout.
        """
        async with self._call_transaction(claim, resources, timeout):
            [(last, unresolved)] = await self._fetch(
                "SELECT coalesce(max(sequence), 0),"
                " coalesce(bool_or(status = 'started'), false)"
                " FROM steps WHERE task_id = %s",
                (claim.task_id,),
            )
            if unresolved:
                raise UnresolvedStepError(f"step {last} has no recorded result")
            sequence = last + 1
            await self._conn.execute(
                "INSERT INTO steps (task_id, sequence, fencing_token, tool, tool_class,"
                " input, idempotency_key) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (
                    claim.task_id,
                    sequence,
                    claim.fencing_token,
                    tool,
                    tool_class,
                    Jsonb(input),
                    f"{claim.task_id}:{sequence}",
                ),
            )
            return await self._step_event(claim, sequence, "step.started")

    async def restart_step(
        self,
        claim: Claim,
        sequence: int,
        *,
        resources: Mapping[str, LockMode],
        timeout: timedelta,
    ) -> Step:
        """Authorize repeating a call interrupted in an earlier attempt."""
        async with self._call_transaction(claim, resources, timeout):
            rows = await self._fetch(
                "UPDATE steps SET fencing_token = %s, started_at = clock_timestamp()"
                " WHERE task_id = %s AND sequence = %s AND status = 'started'"
                " AND tool_class <> 'unsafe' AND fencing_token < %s RETURNING sequence",
                (claim.fencing_token, claim.task_id, sequence, claim.fencing_token),
            )
            if not rows:
                raise UnresolvedStepError(f"step {sequence} cannot be repeated")
            return await self._step_event(claim, sequence, "step.restarted")

    async def complete_step(
        self,
        claim: Claim,
        sequence: int,
        *,
        result: Any = None,
        error: str | None = None,
    ) -> Step:
        """Record the outcome of a call, if the claim is still current."""
        if error is not None:
            # PostgreSQL text accepts neither of these.
            error = error.replace("\0", "\ufffd").encode(errors="replace").decode()
        async with self._mutex, self._conn.transaction():
            await self._lock_owned_task(claim)
            rows = await self._fetch(
                "UPDATE steps SET status = 'completed', result = %s, error = %s,"
                " completed_at = clock_timestamp()"
                " WHERE task_id = %s AND sequence = %s AND fencing_token = %s"
                " AND status = 'started' RETURNING sequence",
                (
                    None if result is None else Jsonb(result),
                    error,
                    claim.task_id,
                    sequence,
                    claim.fencing_token,
                ),
            )
            if not rows:
                raise ValueError(f"step {sequence} is not in progress")
            return await self._step_event(claim, sequence, "step.completed")

    @asynccontextmanager
    async def _call_transaction(
        self, claim: Claim, resources: Mapping[str, LockMode], timeout: timedelta
    ) -> AsyncIterator[None]:
        _check_resources(resources)
        async with self._mutex, self._conn.transaction():
            await self._lock_owned_task(claim)
            held = await self._fetch(
                "SELECT resource_key, mode FROM resource_locks WHERE task_id = %s",
                (claim.task_id,),
            )
            for key, mode in resources.items():
                if not any(
                    (key == held_key or key.startswith(held_key + "/"))
                    and held_mode in ("exclusive", mode)
                    for held_key, held_mode in held
                ):
                    raise ResourceNotLockedError(
                        f"task {claim.task_id} has no {mode} lock on {key!r}"
                    )
            await self._conn.execute(
                "UPDATE tasks SET lease_expires_at ="
                " greatest(lease_expires_at, clock_timestamp() + %s) WHERE id = %s",
                (timeout + _CALL_MARGIN, claim.task_id),
            )
            yield

    async def _lock_owned_task(self, claim: Claim) -> None:
        """Check ownership and keep it unchanged until the transaction ends."""
        rows = await self._fetch(
            "SELECT lease_expires_at > clock_timestamp() FROM tasks"
            " WHERE id = %s AND fencing_token = %s AND state = 'running' FOR UPDATE",
            (claim.task_id, claim.fencing_token),
        )
        if rows != [(True,)]:
            raise _lease_lost(claim)

    async def _step_event(self, claim: Claim, sequence: int, event_type: str) -> Step:
        async with self._conn.cursor(row_factory=class_row(Step)) as cursor:
            await cursor.execute(
                f"SELECT {_STEP_COLUMNS} FROM steps WHERE task_id = %s AND sequence = %s",
                (claim.task_id, sequence),
            )
            step = await cursor.fetchone()
        assert step is not None
        payload = {
            "sequence": sequence,
            "tool": step.tool,
            "fencing_token": claim.fencing_token,
        }
        if step.error is not None:
            payload["error"] = step.error
        await self._record([claim.task_id], event_type, payload)
        return step

    async def _finish(
        self, claim: Claim, state: str, reason: str | None, result: Any
    ) -> None:
        await self._lock_owned_task(claim)
        if await self._effects_in_doubt(claim.task_id):
            raise UnresolvedStepError(
                f"task {claim.task_id} has a call without a recorded result"
            )
        await self._close(claim.task_id, state, reason, result)

    async def _effects_in_doubt(self, task_id: UUID, *, unsafe_only: bool = False) -> bool:
        """Whether a call may have left resources in an inconsistent state."""
        classes = ["unsafe"] if unsafe_only else ["unsafe", "idempotent"]
        return bool(
            await self._fetch(
                "SELECT FROM steps WHERE task_id = %s AND status = 'started'"
                " AND tool_class = ANY(%s)",
                (task_id, classes),
            )
        )

    async def _end_attempt(self, task_id: UUID, reason: str) -> None:
        [(attempts, max_attempts)] = await self._fetch(
            "SELECT attempts, max_attempts FROM tasks WHERE id = %s", (task_id,)
        )
        if await self._effects_in_doubt(task_id, unsafe_only=True):
            await self._send_to_review(task_id, reason)
        elif attempts < max_attempts:
            # It keeps its locks: if others changed its resources now, the
            # results in its journal would no longer be true.
            delay = min(self._retry_delay * 2 ** min(attempts - 1, 30), MAX_RETRY_DELAY)
            await self._conn.execute(
                "UPDATE tasks SET state = 'ready', state_reason = %s,"
                " lease_owner = NULL, lease_expires_at = NULL,"
                " available_at = clock_timestamp() + %s WHERE id = %s",
                (reason, delay, task_id),
            )
            await self._record(
                [task_id], "task.retried", {"reason": reason, "attempt": attempts}
            )
        elif await self._effects_in_doubt(task_id):
            await self._send_to_review(task_id, f"no attempts left: {reason}")
        else:
            await self._close(task_id, "failed", f"no attempts left: {reason}")

    async def _send_to_review(self, task_id: UUID, reason: str) -> None:
        """Stop the task, keeping its locks, until a person decides."""
        await self._conn.execute(
            "UPDATE tasks SET state = 'needs_review', state_reason = %s,"
            " blocked_since = NULL, lease_owner = NULL, lease_expires_at = NULL"
            " WHERE id = %s",
            (reason, task_id),
        )
        await self._record([task_id], "task.needs_review", {"reason": reason})

    async def _close(
        self, task_id: UUID, state: str, reason: str | None, result: Any = None
    ) -> None:
        """Move a task to a final state. Unless it succeeded, cancel its dependents."""
        await self._conn.execute(
            """
            UPDATE tasks
            SET state = %s, state_reason = %s, result = %s,
                finished_at = clock_timestamp(), blocked_since = NULL,
                lease_owner = NULL, lease_expires_at = NULL
            WHERE id = %s
            """,
            (state, reason, None if result is None else Jsonb(result), task_id),
        )
        await self._conn.execute(
            "DELETE FROM resource_locks WHERE task_id = %s", (task_id,)
        )
        await self._record(
            [task_id], f"task.{state}", {} if reason is None else {"reason": reason}
        )
        if state == "succeeded":
            return
        cancel_reason = f"dependency {task_id} {state}"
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
            (task_id, cancel_reason),
        )
        await self._record(
            [row[0] for row in cancelled], "task.cancelled", {"reason": cancel_reason}
        )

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
                       dedup_key, lease_owner, attempts, max_attempts, created_at,
                       finished_at
                FROM tasks WHERE id = %s
                """,
                (task_id,),
            )
            task = await cursor.fetchone()
        if task is None:
            raise UnknownTaskError(f"task {task_id} does not exist")
        return task

    async def _fetch(
        self, query: str, params: Sequence[Any] | Mapping[str, Any]
    ) -> list[tuple]:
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


def _check_resources(resources: Mapping[str, LockMode]) -> None:
    for key, mode in resources.items():
        if any(segment in ("", ".", "..") for segment in key.split("/")):
            raise ValueError(f"invalid resource key: {key!r}")
        if mode not in ("shared", "exclusive"):
            raise ValueError(f"invalid lock mode for {key!r}: {mode!r}")


def _lease_lost(claim: Claim) -> LeaseLostError:
    return LeaseLostError(
        f"claim {claim.fencing_token} on task {claim.task_id} is no longer current"
    )
