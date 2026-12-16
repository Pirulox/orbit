import asyncio
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pytest

from orbit import TaskFailedError, TaskStore, Tool, ToolRuntime, Worker, run

NO_DELAY = timedelta(0)


def nothing(input):
    return {}


async def ping(call):
    return "pong"


def make_worker(store, agent, *tools):
    runtime = ToolRuntime(store, tools, {"x": [tool.name for tool in tools]})
    return Worker(
        "w", store, runtime, {"x": agent}, poll_interval=timedelta(milliseconds=50)
    )


async def test_runs_agent(conn, database_url):
    async def agent(session):
        return [session.claim.payload["n"], await session.call("ping")]

    async with TaskStore.connect(database_url) as store:
        worker = make_worker(store, agent, Tool("ping", ping, nothing))
        assert not await worker.run_one()
        task = await store.create("x", {"n": 1})
        assert await worker.run_one()
        assert (await store.get(task.id)).result == [1, "pong"]


async def test_agent_errors_are_retried(conn, database_url):
    attempts = 0

    async def agent(session):
        nonlocal attempts
        attempts += 1
        raise RuntimeError("boom")

    async with TaskStore.connect(database_url, retry_delay=NO_DELAY) as store:
        task = await store.create("x", max_attempts=2)
        worker = make_worker(store, agent)
        while await worker.run_one():
            pass
        failed = await store.get(task.id)
        assert (failed.state, attempts) == ("failed", 2)
        assert "RuntimeError: boom" in failed.state_reason


async def test_permanent_failure_is_not_retried(conn, database_url):
    async def agent(session):
        raise TaskFailedError("impossible")

    async with TaskStore.connect(database_url) as store:
        task = await store.create("x")
        await make_worker(store, agent).run_one()
        failed = await store.get(task.id)
        assert (failed.state, failed.state_reason) == ("failed", "impossible")


async def test_agent_cannot_hide_an_unknown_outcome(conn, database_url):
    async def broken(call):
        raise ConnectionError

    async def agent(session):
        try:
            await session.call("broken")
        except Exception:
            pass
        return "all good"

    async with TaskStore.connect(database_url) as store:
        task = await store.create("x")
        await make_worker(store, agent, Tool("broken", broken, nothing)).run_one()
        assert (await store.get(task.id)).state == "needs_review"


async def test_heartbeats_keep_a_slow_agent_alive(conn, database_url):
    async def agent(session):
        await asyncio.sleep(1.5)
        return "done"

    async with TaskStore.connect(database_url, lease=timedelta(seconds=0.6)) as store:
        task = await store.create("x")
        await make_worker(store, agent).run_one()
        finished = await store.get(task.id)
        assert (finished.state, finished.attempts) == ("succeeded", 1)


async def test_cancelling_stops_the_agent(conn, database_url):
    started, stopped = asyncio.Event(), False

    async def agent(session):
        nonlocal stopped
        started.set()
        try:
            await asyncio.sleep(60)
        finally:
            stopped = True

    async with TaskStore.connect(database_url, lease=timedelta(seconds=1)) as store:
        task = await store.create("x")
        running = asyncio.create_task(make_worker(store, agent).run_one())
        await started.wait()
        await store.cancel(task.id)
        async with asyncio.timeout(10):
            await running
        assert stopped
        assert (await store.get(task.id)).state == "cancelled"


async def test_run_recovers_tasks_of_dead_workers_until_stopped(conn, database_url):
    stop = asyncio.Event()

    async def agent(session):
        stop.set()
        return session.claim.attempt

    async with TaskStore.connect(database_url, retry_delay=NO_DELAY) as store:
        task = await store.create("x")
        await store.claim("dead", ["x"])
        conn.execute("UPDATE tasks SET lease_expires_at = now() - interval '1 s'")
        async with asyncio.timeout(20):
            await make_worker(store, agent).run(stop)
        assert (await store.get(task.id)).result == 2


# Crash tests: a worker process dies at a chosen point of its second call.

POINTS = [
    "before_start",
    "after_start",
    "during_tool",
    "before_record",
    "after_record",
    "before_finish",
    "after_finish",
]


def write_line(call):
    """Append a line. If ``dedup`` is set, only once per idempotency key."""
    path = Path(call.input["path"])
    if os.environ.get("ORBIT_CRASH") == "during_tool" and call.input["n"] == 2:
        path.with_suffix(".started").touch()
        import time

        time.sleep(1.5)  # The worker dies now, and must take this with it.
    lines = path.read_text().splitlines() if path.exists() else []
    if call.input["dedup"] and any(call.idempotency_key in line for line in lines):
        return
    with path.open("a") as file:
        file.write(f"{call.input['n']} {call.idempotency_key}\n")


async def two_lines(session):
    for n in range(len(session.history) + 1, 3):
        await session.call("write", session.claim.payload | {"n": n})


def crash_worker(store, tool_class):
    return make_worker(store, two_lines, Tool("write", write_line, nothing, tool_class))


async def die_at(point, database_url, tool_class):
    """Runs in another process. os._exit skips all cleanup, like a kill."""
    async with TaskStore.connect(database_url) as store:
        start, complete, succeed = store.start_step, store.complete_step, store.succeed

        async def start_step(*args, **kwargs):
            second = kwargs["input"]["n"] == 2
            if second and point == "before_start":
                os._exit(9)
            step = await start(*args, **kwargs)
            if second and point == "after_start":
                os._exit(9)
            if second and point == "during_tool":
                asyncio.create_task(die_when_started(kwargs["input"]["path"]))
            return step

        async def complete_step(claim, sequence, **kwargs):
            if sequence == 2 and point == "before_record":
                os._exit(9)
            step = await complete(claim, sequence, **kwargs)
            if sequence == 2 and point == "after_record":
                os._exit(9)
            return step

        async def finish(*args):
            if point == "before_finish":
                os._exit(9)
            await succeed(*args)
            os._exit(9)

        store.start_step, store.complete_step = start_step, complete_step
        store.succeed = finish
        await crash_worker(store, tool_class).run_one()


async def die_when_started(path):
    while not Path(path).with_suffix(".started").exists():
        await asyncio.sleep(0.01)
    os._exit(9)


@pytest.mark.parametrize("tool_class", ["idempotent", "unsafe"])
@pytest.mark.parametrize("point", POINTS)
async def test_worker_crash(conn, database_url, tmp_path, point, tool_class):
    path = tmp_path / "out.txt"
    async with TaskStore.connect(database_url, retry_delay=NO_DELAY) as store:
        task = await store.create(
            "x",
            {"path": str(path), "dedup": tool_class == "idempotent"},
            resources={"file": "exclusive"},
        )
        died = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, __file__, point, database_url, tool_class],
            env=os.environ
            | {
                "ORBIT_CRASH": point,
                "PYTHONPATH": os.pathsep.join(filter(None, sys.path)),
            },
            timeout=30,
        )
        assert died.returncode == 9
        if point == "during_tool":
            await asyncio.sleep(2)  # An orphaned tool would write by now.
            assert len(path.read_text().splitlines()) == 1

        conn.execute(
            "UPDATE tasks SET lease_expires_at = now() - interval '1 s'"
            " WHERE state = 'running'"
        )
        await store.recover_expired()
        await crash_worker(store, tool_class).run_one()

        state = (await store.get(task.id)).state
        in_doubt = point in ("after_start", "during_tool", "before_record")
        if tool_class == "unsafe" and in_doubt:
            assert state == "needs_review"
            happened = point == "before_record"
            await store.resolve_review(
                task.id, "happened" if happened else "not_happened"
            )
            # The agent sees two steps in its history and does not repeat them.
            await crash_worker(store, tool_class).run_one()
            expected = 2 if happened else 1
        else:
            expected = 2
        assert (await store.get(task.id)).state == "succeeded"
        lines = path.read_text().splitlines()
        assert [line.split()[0] for line in lines] == ["1", "2"][:expected]
    assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (0,)


if __name__ == "__main__":
    run(die_at(*sys.argv[1:]))
