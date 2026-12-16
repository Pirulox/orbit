"""The ``orbit`` command. It reads the database address from ORBIT_DATABASE_URL."""

import argparse
import asyncio
import importlib
import json
import logging
import os
import signal
import sys
from datetime import timedelta
from typing import Any
from uuid import UUID

import psycopg

from orbit._loop import run
from orbit.db import migrate
from orbit.tasks import (
    DEFAULT_LEASE,
    NotInReviewError,
    Task,
    TaskStore,
    UnknownTaskError,
)
from orbit.worker import App, serve

STATES = (
    "pending",
    "ready",
    "running",
    "needs_review",
    "succeeded",
    "failed",
    "cancelled",
)


class UsageError(Exception):
    """The command cannot run as given."""


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        # Some Windows consoles cannot show every character.
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")
    if args.command == "migrate":
        return migrate.main()
    database_url = os.environ.get("ORBIT_DATABASE_URL")
    if not database_url:
        print("ORBIT_DATABASE_URL is not set", file=sys.stderr)
        return 2
    try:
        run(args.run(args, database_url))
    except Exception as error:
        while isinstance(error, ExceptionGroup):
            error = error.exceptions[0]
        if isinstance(error, psycopg.errors.UndefinedTable | psycopg.errors.UndefinedColumn):
            print("The database is not up to date: run 'orbit migrate'", file=sys.stderr)
        elif isinstance(
            error,
            UsageError | UnknownTaskError | NotInReviewError | psycopg.OperationalError,
        ):
            print(f"Error: {error}", file=sys.stderr)
        else:
            raise
        return 1
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="orbit", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("migrate", help="create or update the database schema")

    worker = commands.add_parser("worker", help="run agents until interrupted")
    worker.add_argument("app", help="the App to run, as module:variable")
    worker.add_argument("--id", default=f"worker-{os.getpid()}", help="name of the worker")
    worker.add_argument(
        "--lease",
        type=_seconds,
        default=DEFAULT_LEASE,
        metavar="SECONDS",
        help="how long a dead worker keeps its task (default: 60)",
    )
    worker.set_defaults(run=_worker)

    tasks = commands.add_parser("tasks", help="list tasks, newest first")
    tasks.add_argument("--state", choices=STATES)
    tasks.add_argument("--limit", type=int, default=50)
    tasks.set_defaults(run=_tasks)

    show = commands.add_parser("show", help="show a task, its calls and its history")
    show.add_argument("task", type=UUID)
    show.set_defaults(run=_show)

    resolve = commands.add_parser(
        "resolve", help="decide about a task in needs_review"
    )
    resolve.add_argument("task", type=UUID)
    resolve.add_argument(
        "decision",
        choices=("happened", "not-happened", "fail"),
        help="whether the call without a result took effect, or give up the task",
    )
    resolve.add_argument(
        "--result", type=_json, help="result of the call as JSON, if it happened"
    )
    resolve.add_argument("--note", default="", help="reason, kept in the history")
    resolve.set_defaults(run=_resolve)

    cancel = commands.add_parser("cancel", help="cancel a task and its dependents")
    cancel.add_argument("task", type=UUID)
    cancel.add_argument("--reason", default="cancelled")
    cancel.set_defaults(run=_cancel)
    return parser


def _seconds(text: str) -> timedelta:
    value = timedelta(seconds=float(text))
    if value <= timedelta(0):
        raise ValueError
    return value


def _json(text: str) -> Any:
    return json.loads(text)


def _text(value: Any) -> str:
    """Format a value as JSON, which also escapes terminal control codes."""
    return json.dumps(value, ensure_ascii=False)


async def _worker(args: argparse.Namespace, database_url: str) -> None:
    app = _load_app(args.app)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def interrupted(signum: int, frame: object) -> None:
        # A second signal stops the worker at once, as if it had crashed.
        signal.signal(signum, signal.SIG_DFL)
        loop.call_soon_threadsafe(stop.set)

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, interrupted)
    print(f"{args.id} is running. Press Ctrl+C to finish the current task and stop.")
    await serve(database_url, args.id, app, stop, lease=args.lease)


def _load_app(path: str) -> App:
    module_name, separator, variable = path.partition(":")
    if not (module_name and separator and variable):
        raise UsageError(f"expected module:variable, not {path!r}")
    sys.path.insert(0, os.getcwd())
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as error:
        raise UsageError(f"cannot import {module_name}: {error}") from error
    app = getattr(module, variable, None)
    if not isinstance(app, App):
        raise UsageError(f"{path} is not an orbit.App")
    return app


async def _tasks(args: argparse.Namespace, database_url: str) -> None:
    async with TaskStore.connect(database_url) as store:
        tasks = await store.list_tasks(state=args.state, limit=args.limit)
    for task in tasks:
        print(_summary(task))
    if not tasks:
        print("No tasks")


def _summary(task: Task) -> str:
    line = f"{task.id}  {task.state:<12}  {_text(task.agent_type)}"
    if task.lease_owner is not None:
        line += f"  worker={_text(task.lease_owner)}"
    if task.state_reason is not None:
        line += f"  reason={_text(task.state_reason)}"
    return line


async def _show(args: argparse.Namespace, database_url: str) -> None:
    async with TaskStore.connect(database_url) as store:
        task = await store.get(args.task)
        steps = await store.steps(args.task)
        events = await store.events(args.task)
        blockers = await store.blocked_by(args.task)
    print(_summary(task))
    print(f"attempts: {task.attempts} of {task.max_attempts}")
    print(f"payload: {_text(task.payload)}")
    if task.state == "succeeded":
        print(f"result: {_text(task.result)}")
    if blockers:
        print("blocked by: " + ", ".join(map(str, blockers)))
    print("\nCalls:")
    for step in steps:
        print(f"  {step.sequence}. {_text(step.tool)} ({step.tool_class})", end=" ")
        print(_text(step.input))
        if step.status == "started":
            print("     no recorded result")
        elif step.error is not None:
            print(f"     error: {_text(step.error)}")
        else:
            print(f"     result: {_text(step.result)}")
    print("\nHistory:")
    for event in events:
        time = event.created_at.astimezone().strftime("%Y-%m-%d %H:%M:%S")
        print(f"  {time}  {event.type:<18}  {_text(event.payload)}")


async def _resolve(args: argparse.Namespace, database_url: str) -> None:
    if args.result is not None and args.decision != "happened":
        raise UsageError("--result only makes sense with 'happened'")
    async with TaskStore.connect(database_url) as store:
        task = await store.resolve_review(
            args.task,
            args.decision.replace("-", "_"),
            result=args.result,
            note=args.note,
        )
    print(_summary(task))


async def _cancel(args: argparse.Namespace, database_url: str) -> None:
    async with TaskStore.connect(database_url) as store:
        print(_summary(await store.cancel(args.task, args.reason)))


if __name__ == "__main__":
    sys.exit(main())
