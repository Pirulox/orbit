import asyncio
import os
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

import pytest

from orbit import (
    LeaseLostError,
    ResourceNotLockedError,
    TaskStore,
    Tool,
    ToolError,
    ToolNotAllowedError,
    ToolRuntime,
    UnknownOutcomeError,
    UnresolvedStepError,
)


# Ordinary functions run in another process, so they live at module level.
def append(call):
    with open(call.input["path"], "a") as file:
        file.write(call.idempotency_key + "\n")
    return {"written": True}


def append_later(call):
    Path(call.input["path"] + ".started").touch()
    time.sleep(call.input["delay"])
    return append(call)


def refuse(call):
    raise ToolError("no such user")


def crash(call):
    raise RuntimeError("boom")


def return_object(call):
    return object()


async def return_nul(call):
    return "a\0b"


async def echo(call):
    return call.input


def files(input):
    return {f"file:{input['name']}": "exclusive"}


def nothing(input):
    return {}


def make_runtime(store, *tools, agent="x"):
    return ToolRuntime(store, tools, {agent: [tool.name for tool in tools]})


async def claim_new(store, **options):
    await store.create("x", **options)
    return await store.claim("w", ["x"])


def release(conn):
    """What the M5 reaper will do with a dead worker's task."""
    conn.execute("DELETE FROM resource_locks")
    conn.execute(
        "UPDATE tasks SET state = 'ready', lease_owner = NULL, lease_expires_at = NULL"
    )


def expire(conn):
    conn.execute("UPDATE tasks SET lease_expires_at = now() - interval '1 s'")


async def test_call_is_journaled(conn, database_url, tmp_path):
    path = tmp_path / "out"
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        session = await make_runtime(store, Tool("append", append, nothing)).open(claim)
        assert await session.call("append", {"path": str(path)}) == {"written": True}
        [step] = await store.steps(claim.task_id)
        assert session.history == [step]
        assert (step.status, step.result) == ("completed", {"written": True})
        assert path.read_text() == step.idempotency_key + "\n"
        await store.succeed(claim)
    types = [row[0] for row in conn.execute("SELECT type FROM events ORDER BY id")]
    assert types[2:] == ["step.started", "step.completed", "task.succeeded"]


async def test_new_attempt_sees_completed_steps(conn, database_url, tmp_path):
    path = tmp_path / "out"
    async with TaskStore.connect(database_url) as store:
        runtime = make_runtime(store, Tool("append", append, nothing))
        first = await runtime.open(await claim_new(store))
        await first.call("append", {"path": str(path)})
        release(conn)
        second = await runtime.open(await store.claim("w2", ["x"]))
        assert second.history == first.history
        await second.call("append", {"path": str(path)})
        assert [step.sequence for step in second.history] == [1, 2]
        with pytest.raises(LeaseLostError):
            await first.call("append", {"path": str(path)})
    assert len(path.read_text().splitlines()) == 2


async def test_stale_worker_cannot_start_a_call(conn, database_url, tmp_path):
    path = tmp_path / "out"
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        session = await make_runtime(store, Tool("append", append, nothing)).open(claim)
        expire(conn)
        with pytest.raises(LeaseLostError):
            await session.call("append", {"path": str(path)})
        assert await store.steps(claim.task_id) == []
    assert not path.exists()


async def test_stale_worker_cannot_record_a_result(conn, database_url):
    async def lose_lease(call):
        expire(conn)
        return "late"

    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        session = await make_runtime(store, Tool("slow", lose_lease, nothing)).open(claim)
        with pytest.raises(LeaseLostError):
            await session.call("slow")
        [step] = await store.steps(claim.task_id)
        assert (step.status, step.result) == ("started", None)


async def test_only_allowed_tools(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        runtime = make_runtime(store, Tool("echo", echo, nothing), agent="other")
        session = await runtime.open(claim)
        for name in ("echo", "missing"):
            with pytest.raises(ToolNotAllowedError):
                await session.call(name)
        assert await store.steps(claim.task_id) == []


@pytest.mark.parametrize(
    ("declared", "accepted"),
    [
        ({"file:a": "exclusive"}, True),
        ({"file:a": "shared"}, False),
        ({"file:a/b": "exclusive"}, False),
        ({"file:ab": "exclusive"}, False),
        ({}, False),
    ],
)
async def test_resources_must_be_locked(conn, database_url, declared, accepted):
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store, resources=declared)
        session = await make_runtime(store, Tool("echo", echo, files)).open(claim)
        if accepted:
            await session.call("echo", {"name": "a"})
            await session.call("echo", {"name": "a/child"})
        else:
            with pytest.raises(ResourceNotLockedError):
                await session.call("echo", {"name": "a"})
            assert await store.steps(claim.task_id) == []


async def test_reported_failure_lets_the_agent_continue(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        tools = Tool("refuse", refuse, nothing), Tool("echo", echo, nothing)
        session = await make_runtime(store, *tools).open(claim)
        with pytest.raises(ToolError, match="no such user"):
            await session.call("refuse")
        assert session.history[0].error == "no such user"
        assert await session.call("echo", {"a": 1}) == {"a": 1}
        await store.succeed(claim)


async def test_unknown_outcome_stops_the_attempt(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        tools = Tool("crash", crash, nothing), Tool("echo", echo, nothing)
        session = await make_runtime(store, *tools).open(claim)
        with pytest.raises(UnknownOutcomeError, match="boom"):
            await session.call("crash")
        for operation in (
            session.call("echo"),
            store.succeed(claim),
            store.fail(claim, "gave up"),
        ):
            with pytest.raises(UnresolvedStepError):
                await operation


@pytest.mark.parametrize("function", [return_object, return_nul])
async def test_unstorable_result_is_a_known_failure(conn, database_url, function):
    async with TaskStore.connect(database_url) as store:
        claim = await claim_new(store)
        session = await make_runtime(store, Tool("odd", function, nothing)).open(claim)
        with pytest.raises(ToolError, match="JSON"):
            await session.call("odd")
        await store.succeed(claim)


def test_blocking_function_must_be_at_module_level():
    with pytest.raises(ValueError, match="top level"):
        Tool("local", lambda call: None, nothing)


async def test_timeout_kills_the_tool(conn, database_url, tmp_path):
    path = tmp_path / "out"
    tool = Tool("later", append_later, nothing, timeout=timedelta(seconds=2))
    async with TaskStore.connect(database_url) as store:
        session = await make_runtime(store, tool).open(await claim_new(store))
        with pytest.raises(UnknownOutcomeError, match="Timeout"):
            await session.call("later", {"path": str(path), "delay": 3})
    assert Path(f"{path}.started").exists()
    await asyncio.sleep(2)
    assert not path.exists()


async def test_async_timeout(conn, database_url):
    async def hang(call):
        await asyncio.sleep(60)

    tool = Tool("hang", hang, nothing, timeout=timedelta(milliseconds=200))
    async with TaskStore.connect(database_url) as store:
        session = await make_runtime(store, tool).open(await claim_new(store))
        with pytest.raises(UnknownOutcomeError, match="Timeout"):
            await session.call("hang")


async def test_lease_outlasts_the_call(conn, database_url, tmp_path):
    tool = Tool("later", append_later, nothing, timeout=timedelta(minutes=10))
    async with TaskStore.connect(database_url, lease=timedelta(seconds=30)) as store:
        claim = await claim_new(store)
        session = await make_runtime(store, tool).open(claim)
        call = asyncio.create_task(
            session.call("later", {"path": str(tmp_path / "out"), "delay": 0.5})
        )
        beats = 0
        while not call.done():
            await store.heartbeat(claim)
            beats += 1
            await asyncio.sleep(0.05)
        await call
    assert beats > 5  # The blocking tool did not stop the event loop.
    [remaining] = conn.execute("SELECT lease_expires_at - now() FROM tasks").fetchone()
    assert remaining > timedelta(minutes=9)


@pytest.mark.parametrize("tool_class", ["read_only", "idempotent", "unsafe"])
async def test_resuming_an_interrupted_call(conn, database_url, tool_class):
    calls = []

    async def flaky(call):
        calls.append(call)
        if len(calls) == 1:
            raise ConnectionError("connection lost")
        return "done"

    async with TaskStore.connect(database_url) as store:
        runtime = make_runtime(store, Tool("flaky", flaky, nothing, tool_class))
        session = await runtime.open(await claim_new(store))
        with pytest.raises(UnknownOutcomeError):
            await session.call("flaky", {"n": 1})
        release(conn)
        claim = await store.claim("w2", ["x"])
        if tool_class == "unsafe":
            with pytest.raises(UnresolvedStepError):
                await runtime.open(claim)
            assert len(calls) == 1
        else:
            session = await runtime.open(claim)
            assert [step.result for step in session.history] == ["done"]
            assert calls[0] == calls[1]  # Same input and idempotency key.


WORKER = """
import asyncio, sys
from datetime import timedelta
from orbit.tools import ToolCall, _run_in_process
from test_tools import append_later

if __name__ == "__main__":
    call = ToolCall({"path": sys.argv[1], "delay": 2}, "k")
    asyncio.run(_run_in_process(append_later, call, timedelta(minutes=1)))
"""


def test_tool_dies_with_its_worker(tmp_path):
    path = tmp_path / "out"
    script = tmp_path / "worker.py"
    script.write_text(WORKER)
    # On Windows, sys.executable is a launcher that starts the real
    # interpreter; killing the launcher would not be the same.
    python = getattr(sys, "_base_executable", sys.executable)
    environment = os.environ | {"PYTHONPATH": os.pathsep.join(filter(None, sys.path))}
    worker = subprocess.Popen([python, str(script), str(path)], env=environment)
    deadline = time.monotonic() + 20
    while not Path(f"{path}.started").exists():
        assert worker.poll() is None and time.monotonic() < deadline
        time.sleep(0.02)
    worker.kill()
    worker.wait()
    time.sleep(3)
    assert not path.exists()
