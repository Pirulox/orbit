"""Workers claim tasks and run the agents that carry them out."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg

from orbit.tasks import (
    DEFAULT_LEASE,
    Claim,
    LeaseLostError,
    TaskStore,
    UnresolvedStepError,
)
from orbit.tools import Session, Tool, ToolRuntime

_RECONNECT_SECONDS = 2

logger = logging.getLogger(__name__)

# Receives the session of a claimed task and returns the result of the task.
# ``session.claim.payload`` says what to do, and ``session.history`` what
# earlier attempts already did.
type Agent = Callable[[Session], Awaitable[Any]]


class TaskFailedError(Exception):
    """Raised by an agent when trying again would not help."""


@dataclass(frozen=True)
class App:
    """Everything a worker needs to know to run your agents."""

    agents: Mapping[str, Agent]
    tools: Sequence[Tool]
    # The names of the tools that each agent type may use.
    allowed: Mapping[str, Collection[str]]


class Worker:
    """Runs one task at a time. Start several processes to run more."""

    def __init__(
        self,
        worker_id: str,
        store: TaskStore,
        runtime: ToolRuntime,
        agents: Mapping[str, Agent],
        *,
        poll_interval: timedelta = timedelta(seconds=1),
    ) -> None:
        self._id = worker_id
        self._store = store
        self._runtime = runtime
        self._agents = dict(agents)
        self._poll_seconds = poll_interval.total_seconds()

    async def run(self, stop: asyncio.Event) -> None:
        """Work until ``stop`` is set, finishing the task in progress."""
        async with asyncio.TaskGroup() as group:
            group.create_task(self._recover(stop))
            while not stop.is_set():
                if not await self.run_one():
                    await _wait(stop, self._poll_seconds)

    async def run_one(self) -> bool:
        """Claim and run one task. Returns False if there was none."""
        claim = await self._store.claim(self._id, list(self._agents))
        if claim is None:
            return False
        logger.info("%s started task %s", self._id, claim.task_id)
        try:
            await self._run(claim)
        except LeaseLostError:
            # The task was cancelled or belongs to another worker.
            logger.info("%s lost task %s", self._id, claim.task_id)
        else:
            logger.info("%s ended its attempt at task %s", self._id, claim.task_id)
        return True

    async def _run(self, claim: Claim) -> None:
        try:
            result = await self._run_agent(claim)
            await self._store.succeed(claim, result)
        except LeaseLostError:
            raise
        except TaskFailedError as error:
            try:
                await self._store.fail(claim, str(error) or "failed")
            except UnresolvedStepError:
                await self._store.retry(claim, str(error) or "failed")
        except Exception as error:
            await self._store.retry(claim, f"{type(error).__name__}: {error}")

    async def _run_agent(self, claim: Claim) -> Any:
        """Run the agent, and stop it if the lease is lost."""

        async def work() -> Any:
            session = await self._runtime.open(claim)
            return await self._agents[claim.agent_type](session)

        finished = asyncio.Event()
        agent = asyncio.create_task(work())
        heartbeat = asyncio.create_task(self._heartbeat(claim, finished))
        try:
            await asyncio.wait((agent, heartbeat), return_when=asyncio.FIRST_COMPLETED)
            if not agent.done():
                await heartbeat  # Raises the reason why it stopped.
            return await agent
        finally:
            # An agent being cancelled also kills the tool it was running.
            agent.cancel()
            finished.set()
            await asyncio.gather(agent, heartbeat, return_exceptions=True)

    async def _heartbeat(self, claim: Claim, finished: asyncio.Event) -> None:
        interval = self._store.lease.total_seconds() / 4
        while not await _wait(finished, interval):
            await self._store.heartbeat(claim)

    async def _recover(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self._store.recover_expired()
            await _wait(stop, self._poll_seconds)


async def serve(
    database_url: str,
    worker_id: str,
    app: App,
    stop: asyncio.Event,
    *,
    lease: timedelta = DEFAULT_LEASE,
) -> None:
    """Run a worker until ``stop`` is set, reconnecting to the database if needed.

    A task interrupted by a lost connection is recovered when its lease expires.
    """
    while not stop.is_set():
        try:
            async with TaskStore.connect(database_url, lease=lease) as store:
                runtime = ToolRuntime(store, app.tools, app.allowed)
                await Worker(worker_id, store, runtime, app.agents).run(stop)
        except* psycopg.OperationalError as errors:
            logger.warning("%s lost the database: %s", worker_id, errors.exceptions[0])
            await _wait(stop, _RECONNECT_SECONDS)


async def _wait(event: asyncio.Event, seconds: float) -> bool:
    """Wait until the event is set, at most this long. Returns whether it is."""
    try:
        async with asyncio.timeout(seconds):
            await event.wait()
    except TimeoutError:
        pass
    return event.is_set()
