"""Three workers edit the same files, and one of them is killed halfway.

Run it with ORBIT_DATABASE_URL set, after ``orbit migrate``.
"""

import asyncio
import multiprocessing
import os
import sys
import tempfile
from datetime import timedelta
from pathlib import Path

from demo_app import app, resource

from orbit import TaskStore, run
from orbit.worker import serve

EDITS = {"apples.txt": 4, "bread.txt": 3, "cheese.txt": 1}
LEASE = timedelta(seconds=4)
FINAL = ("succeeded", "failed", "cancelled", "needs_review")


def work(database_url: str, name: str) -> None:
    run(serve(database_url, name, app, asyncio.Event(), lease=LEASE))


async def create_tasks(store: TaskStore, folder: Path) -> dict:
    """Eight edits of three files, then two tasks that depend on them."""
    names, edits = {}, []
    paths = [str(folder / file) for file in EDITS]
    for path, count in zip(paths, EDITS.values()):
        for number in range(1, count + 1):
            task = await store.create(
                "demo.add_line",
                {"path": path, "line": f"line {number}"},
                resources={resource(path): "exclusive"},
            )
            names[task.id] = f"add line {number} to {Path(path).name}"
            edits.append(task.id)
    count = await store.create(
        "demo.count_lines",
        {"paths": paths},
        depends_on=edits,
        resources={resource(path): "shared" for path in paths},
    )
    names[count.id] = "count the lines"
    report = str(folder / "report.txt")
    last = await store.create(
        "demo.add_line",
        {"path": report, "line": "all files counted"},
        depends_on=[count.id],
        resources={resource(report): "exclusive"},
    )
    names[last.id] = "write the report"
    return names


async def watch(store: TaskStore, names: dict, workers: dict):
    """Print what happens, and kill the first worker seen after two tasks finish."""
    states, interrupted = {}, None
    while True:
        tasks = [await store.get(task_id) for task_id in names]
        for task in tasks:
            current = (task.state, task.lease_owner)
            if states.get(task.id) != current:
                states[task.id] = current
                owner = f" by {task.lease_owner}" if task.lease_owner else ""
                if task.state != "pending":
                    print(f"  {names[task.id]}: {task.state}{owner}", flush=True)
        finished = [task for task in tasks if task.state in FINAL]
        if len(finished) == len(tasks):
            return tasks, interrupted
        if interrupted is None and len(finished) >= 2:
            for task in tasks:
                if task.lease_owner in workers:
                    print(f"\n  *** Killing {task.lease_owner} ***")
                    print("  If a tool was starting, it may print an error now.")
                    print("  Its task continues in about ten seconds.\n", flush=True)
                    workers[task.lease_owner].kill()
                    interrupted = task.id
                    break
        await asyncio.sleep(0.1)


def check(tasks: list, folder: Path) -> bool:
    if any(task.state != "succeeded" for task in tasks):
        return False
    return all(
        sorted((folder / file).read_text().splitlines())
        == [f"line {number}" for number in range(1, count + 1)]
        for file, count in EDITS.items()
    )


async def main() -> int:
    database_url = os.environ.get("ORBIT_DATABASE_URL")
    if not database_url:
        print("ORBIT_DATABASE_URL is not set", file=sys.stderr)
        return 2
    with tempfile.TemporaryDirectory() as directory:
        folder = Path(directory).resolve()
        async with TaskStore.connect(database_url) as store:
            names = await create_tasks(store, folder)
            print(f"Created {len(names)} tasks. Starting 3 workers.\n", flush=True)
            processes = multiprocessing.get_context("spawn")
            workers = {
                name: processes.Process(target=work, args=(database_url, name))
                for name in ("worker-1", "worker-2", "worker-3")
            }
            try:
                for process in workers.values():
                    process.start()
                async with asyncio.timeout(120):
                    tasks, interrupted = await watch(store, names, workers)
            finally:
                for process in workers.values():
                    if process.pid is not None:
                        process.kill()
                        process.join()

            if interrupted is not None:
                print(f"\nHistory of the interrupted task ({names[interrupted]}):")
                for event in await store.events(interrupted):
                    time = event.created_at.astimezone().strftime("%H:%M:%S")
                    print(f"  {time}  {event.type:<15} {event.payload}")
        correct = check(tasks, folder) and interrupted is not None
    if correct:
        print("\nEvery task finished, and no line was lost or repeated.")
        return 0
    print("\nSomething went wrong. Inspect the tasks with 'orbit tasks'.")
    return 1


if __name__ == "__main__":
    sys.exit(run(main()))
