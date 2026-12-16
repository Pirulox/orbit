"""Tool Runtime: the only way for an agent to act on shared resources.

Each call is checked and journaled before it runs, and its result is recorded
only while the claim is still current (docs/design/0001-coordination-model.md).

There is no sandbox yet: run only trusted tools.
"""

import asyncio
import inspect
import json
import multiprocessing
import os
import pickle
import signal
import threading
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from multiprocessing.connection import Connection
from typing import Any

import psycopg

from orbit.tasks import (
    Claim,
    LockMode,
    Step,
    TaskStore,
    ToolClass,
    UnresolvedStepError,
)

DEFAULT_TIMEOUT = timedelta(seconds=30)

_processes = multiprocessing.get_context("spawn")


class ToolError(Exception):
    """Raised by a tool to report that it failed and left no effect in doubt.

    It is recorded, and the agent can continue. Any other exception means that
    nobody knows whether the effect happened.
    """


class ToolNotAllowedError(Exception):
    """The tool does not exist or this agent type may not use it."""


class UnknownOutcomeError(Exception):
    """A call did not confirm its result. The attempt cannot continue."""


@dataclass(frozen=True)
class ToolCall:
    """What a tool receives."""

    input: dict[str, Any]
    # The same every time this step is executed, also in later attempts.
    idempotency_key: str


@dataclass(frozen=True)
class Tool:
    """A function that agents can call.

    An ordinary function runs in its own process, which is killed on timeout
    or if the worker dies. It must be defined at the top level of a module.
    Processes that it starts itself are not killed.

    An ``async`` function runs in the worker and is cancelled on timeout. It
    must not block, or the worker could lose its lease.
    """

    name: str
    function: Callable[[ToolCall], Any] | Callable[[ToolCall], Awaitable[Any]]
    # The resources that a call with this input uses. ORBIT cannot detect a
    # wrong answer.
    resources: Callable[[dict[str, Any]], Mapping[str, LockMode]]
    tool_class: ToolClass = "unsafe"
    timeout: timedelta = DEFAULT_TIMEOUT

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("a tool needs a name")
        if self.tool_class not in ("read_only", "idempotent", "unsafe"):
            raise ValueError(f"invalid tool class: {self.tool_class!r}")
        if self.timeout <= timedelta(0):
            raise ValueError("timeout must be positive")
        if not inspect.iscoroutinefunction(self.function):
            try:
                pickle.dumps(self.function)
            except Exception as error:
                raise ValueError(
                    f"{self.name}: the function must be at the top level of a module"
                ) from error


class ToolRuntime:
    def __init__(
        self,
        store: TaskStore,
        tools: Iterable[Tool],
        allowed: Mapping[str, Collection[str]],
    ) -> None:
        """``allowed`` lists the tool names each agent type may use."""
        self._store = store
        self._tools: dict[str, Tool] = {}
        for tool in tools:
            if tool.name in self._tools:
                raise ValueError(f"duplicate tool name: {tool.name}")
            self._tools[tool.name] = tool
        self._allowed = {agent: frozenset(names) for agent, names in allowed.items()}
        for names in self._allowed.values():
            if unknown := names - self._tools.keys():
                raise ValueError(f"unknown tools: {sorted(unknown)}")

    async def open(self, claim: Claim) -> "Session":
        """Start or resume the work of a claimed task.

        If an earlier attempt was interrupted during a call, that call is
        repeated when its class allows it.
        """
        session = Session(self, claim, await self._store.steps(claim.task_id))
        if session.history and session.history[-1].status == "started":
            await session._repeat_last()
        return session

    def _find(self, agent_type: str, name: str) -> Tool:
        if name not in self._allowed.get(agent_type, ()):
            raise ToolNotAllowedError(f"agent type {agent_type!r} cannot use {name!r}")
        return self._tools[name]


class Session:
    """The tool calls of one attempt, which run one at a time."""

    def __init__(self, runtime: ToolRuntime, claim: Claim, history: list[Step]) -> None:
        self._runtime = runtime
        self._store = runtime._store
        self._mutex = asyncio.Lock()
        self.claim = claim
        # Every step of the task, including those of earlier attempts. Agents
        # use it to continue where the last attempt stopped.
        self.history = history

    async def call(self, name: str, input: Mapping[str, Any] | None = None) -> Any:
        """Run a tool and return its result.

        Raises ToolError if the tool reported a failure, UnknownOutcomeError if
        it did not confirm what happened, and LeaseLostError if the task now
        belongs to someone else.
        """
        async with self._mutex:
            tool = self._runtime._find(self.claim.agent_type, name)
            # The tool receives exactly what the journal will contain.
            arguments = json.loads(json.dumps(dict(input or {}), allow_nan=False))
            # Taken before the lease is extended, so the call always ends first.
            deadline = asyncio.get_running_loop().time() + tool.timeout.total_seconds()
            step = await self._store.start_step(
                self.claim,
                tool=name,
                tool_class=tool.tool_class,
                input=arguments,
                resources=tool.resources(arguments),
                timeout=tool.timeout,
            )
            self.history.append(step)
            return await self._execute(tool, step, deadline)

    async def _repeat_last(self) -> None:
        step = self.history[-1]
        tool = self._runtime._find(self.claim.agent_type, step.tool)
        if "unsafe" in (step.tool_class, tool.tool_class):
            raise UnresolvedStepError(
                f"step {step.sequence} ({step.tool}) may have taken effect"
            )
        deadline = asyncio.get_running_loop().time() + tool.timeout.total_seconds()
        step = await self._store.restart_step(
            self.claim,
            step.sequence,
            resources=tool.resources(step.input),
            timeout=tool.timeout,
        )
        self.history[-1] = step
        try:
            await self._execute(tool, step, deadline)
        except ToolError:
            pass  # Recorded in the history, where the agent will see it.

    async def _execute(self, tool: Tool, step: Step, deadline: float) -> Any:
        call = ToolCall(step.input, step.idempotency_key)
        result, error = None, None
        try:
            async with asyncio.timeout_at(deadline):
                if inspect.iscoroutinefunction(tool.function):
                    result = await tool.function(call)
                else:
                    result = await _run_in_process(tool.function, call, tool.timeout)
        except ToolError as failure:
            error = str(failure) or "unspecified error"
        except Exception as failure:
            raise UnknownOutcomeError(
                f"step {step.sequence} ({step.tool}) did not confirm its result:"
                f" {type(failure).__name__}: {failure}"
            ) from failure

        if error is None:
            try:
                self.history[-1] = await self._store.complete_step(
                    self.claim, step.sequence, result=result
                )
                return self.history[-1].result
            except (TypeError, ValueError, RecursionError, psycopg.DataError):
                # The effect did happen, so this must not count as unknown.
                error = "the tool finished, but its result cannot be stored as JSON"
        self.history[-1] = await self._store.complete_step(
            self.claim, step.sequence, error=error
        )
        raise ToolError(error)


async def _run_in_process(
    function: Callable[[ToolCall], Any], call: ToolCall, timeout: timedelta
) -> Any:
    receiver, sender = _processes.Pipe(duplex=False)
    process = _processes.Process(
        target=_process_main,
        args=(sender, function, call, timeout.total_seconds()),
        daemon=True,
    )
    try:
        process.start()
        sender.close()  # So that the receiver notices if the process dies.
        try:
            kind, value = await asyncio.to_thread(receiver.recv)
        except EOFError:
            raise RuntimeError("the tool process died") from None
    finally:
        # Also on timeout and cancellation. Killing it ends the recv() above.
        sender.close()
        if process.pid is not None:
            process.kill()
            process.join()
    if kind == "result":
        return value
    if kind == "tool_error":
        raise ToolError(value)
    raise RuntimeError(value)


def _process_main(
    sender: Connection,
    function: Callable[[ToolCall], Any],
    call: ToolCall,
    timeout: float,
) -> None:
    # Ctrl+C reaches every process of a terminal, but a worker that is asked to
    # stop finishes its task first.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    threading.Thread(target=_limit_lifetime, args=(timeout,), daemon=True).start()
    try:
        message = ("result", function(call))
    except ToolError as error:
        message = ("tool_error", str(error))
    except BaseException as error:
        message = ("exception", f"{type(error).__name__}: {error}")
    try:
        sender.send(message)
    except Exception:
        # It cannot be pickled, so it is not JSON either.
        sender.send(("tool_error", "the tool finished, but its result is not JSON"))


def _limit_lifetime(timeout: float) -> None:
    """Exit with the worker, or on timeout if a paused worker does not kill us."""
    parent = multiprocessing.parent_process()
    assert parent is not None
    parent.join(timeout)
    os._exit(1)
