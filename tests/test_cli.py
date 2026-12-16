import asyncio
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest

from orbit import App, TaskStore, run, serve
from orbit.cli import main

ROOT = Path(__file__).parent.parent


@pytest.fixture
def orbit(database_url, monkeypatch, capsys):
    """Runs a command and returns its exit code, output and errors."""
    monkeypatch.setenv("ORBIT_DATABASE_URL", database_url)

    def command(*args):
        code = main([str(arg) for arg in args])
        captured = capsys.readouterr()
        return code, captured.out, captured.err

    return command


def create(database_url, agent_type="x", *, interrupted=False):
    """Create a task, optionally left with a call in doubt."""

    async def go():
        async with TaskStore.connect(database_url) as store:
            task = await store.create(agent_type, {"to": "\x1b[31mann"})
            if interrupted:
                claim = await store.claim("w", [agent_type])
                await store.start_step(
                    claim,
                    tool="send_email",
                    tool_class="unsafe",
                    input={},
                    resources={},
                    timeout=timedelta(seconds=1),
                )
                await store.retry(claim, "connection lost")
            return task.id

    return run(go())


def test_list_and_show(orbit, database_url):
    assert orbit("tasks") == (0, "No tasks\n", "")
    waiting = create(database_url)
    doubtful = create(database_url, "y", interrupted=True)
    _, output, _ = orbit("tasks")
    assert [line.split()[0] for line in output.splitlines()] == [
        str(doubtful),
        str(waiting),
    ]
    _, output, _ = orbit("tasks", "--state", "needs_review")
    assert str(doubtful) in output and str(waiting) not in output
    code, output, _ = orbit("show", doubtful)
    assert code == 0
    assert "send_email" in output and "no recorded result" in output
    assert "connection lost" in output and "task.needs_review" in output
    assert "\x1b" not in output  # Terminal control codes are escaped.


def test_resolve(orbit, database_url):
    task = create(database_url, interrupted=True)
    code, output, _ = orbit("resolve", task, "happened", "--result", '{"id": 3}')
    assert code == 0 and "ready" in output
    assert '"id": 3' in orbit("show", task)[1]
    code, _, errors = orbit("resolve", task, "fail")
    assert code == 1 and "is ready" in errors


def test_cancel(orbit, database_url):
    task = create(database_url)
    code, output, _ = orbit("cancel", task, "--reason", "mistake")
    assert code == 0 and "cancelled" in output and "mistake" in output


def test_errors_are_explained(orbit, conn, monkeypatch):
    assert "does not exist" in orbit("show", uuid4())[2]
    assert "module:variable" in orbit("worker", "nothing")[2]
    assert "cannot import" in orbit("worker", "missing_module:app")[2]
    assert "not an orbit.App" in orbit("worker", "json:loads")[2]
    conn.execute("DROP SCHEMA public CASCADE")
    conn.execute("CREATE SCHEMA public")
    assert "orbit migrate" in orbit("tasks")[2]
    assert orbit("migrate")[0] == 0
    assert orbit("tasks")[0] == 0
    monkeypatch.delenv("ORBIT_DATABASE_URL")
    assert orbit("tasks")[0] == 2


async def test_worker_reconnects(conn, database_url):
    """It survives losing its connection, and its task is done again."""
    stop, attempts = asyncio.Event(), 0

    async def agent(session):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            # Every connection except the one that runs this query.
            conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND usename = current_user"
                " AND pid <> pg_backend_pid()"
            )
        else:
            stop.set()

    async with TaskStore.connect(database_url) as store:
        task = await store.create("x")
    app = App(agents={"x": agent}, tools=[], allowed={})
    async with asyncio.timeout(30):
        await serve(database_url, "w", app, stop, lease=timedelta(seconds=1))
    async with TaskStore.connect(database_url) as store:
        assert (await store.get(task.id)).state == "succeeded"
    assert attempts == 2


async def test_worker_command(conn, database_url, tmp_path):
    """The real command runs the example, including its tool processes."""
    sys.path.insert(0, str(ROOT / "examples"))
    try:
        from demo_app import resource
    finally:
        sys.path.pop(0)
    path = str(tmp_path / "file.txt")
    async with TaskStore.connect(database_url) as store:
        task = await store.create(
            "demo.add_line",
            {"path": path, "line": "hello"},
            resources={resource(path): "exclusive"},
        )
        worker = subprocess.Popen(
            [
                getattr(sys, "_base_executable", sys.executable),
                *("-m", "orbit.cli", "worker", "demo_app:app"),
            ],
            cwd=ROOT / "examples",
            env=os.environ
            | {
                "ORBIT_DATABASE_URL": database_url,
                "PYTHONPATH": os.pathsep.join(filter(None, sys.path)),
            },
        )
        try:
            async with asyncio.timeout(30):
                while (await store.get(task.id)).state != "succeeded":
                    assert worker.poll() is None
                    await asyncio.sleep(0.1)
        finally:
            worker.kill()
            worker.wait()
    assert Path(path).read_text() == "hello\n"


def test_demo(conn, database_url):
    demo = subprocess.run(
        [sys.executable, str(ROOT / "examples" / "demo.py")],
        env=os.environ | {"ORBIT_DATABASE_URL": database_url},
        capture_output=True,
        text=True,
        timeout=150,
    )
    assert demo.returncode == 0, demo.stdout + demo.stderr
    assert "Killing worker-" in demo.stdout
    with psycopg.connect(database_url) as check:
        [retried] = check.execute(
            "SELECT count(*) FROM events WHERE type = 'task.retried'"
        ).fetchone()
    assert retried == 1
