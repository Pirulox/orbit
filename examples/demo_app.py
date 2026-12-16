"""Two small agents that edit text files. They follow fixed rules: no AI model."""

import asyncio
import os
from datetime import timedelta
from pathlib import Path

from orbit import App, Session, Tool, ToolCall


def resource(path: str) -> str:
    """The key that identifies a file. Tasks and tools must agree on it."""
    return "file:" + Path(path).as_posix().strip("/")


def read_file(call: ToolCall) -> str:
    path = Path(call.input["path"])
    return path.read_text(encoding="utf-8") if path.exists() else ""


def write_file(call: ToolCall) -> None:
    # Repeating it gives the same file, so it can be declared as idempotent.
    path = Path(call.input["path"])
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(call.input["text"], encoding="utf-8", newline="\n")
    os.replace(temporary, path)


async def add_line(session: Session) -> None:
    """Add a line to a file. Without locks, simultaneous edits would be lost."""
    task = session.claim.payload
    # An interrupted task continues after the calls that it already completed.
    if len(session.history) == 0:
        await session.call("read_file", {"path": task["path"]})
    await asyncio.sleep(1)  # A real agent would be thinking here.
    if len(session.history) == 1:
        text = session.history[0].result + task["line"] + "\n"
        await session.call("write_file", {"path": task["path"], "text": text})


async def count_lines(session: Session) -> dict[str, int]:
    """Count the lines of several files."""
    paths = session.claim.payload["paths"]
    for path in paths[len(session.history) :]:
        await session.call("read_file", {"path": path})
    return {
        Path(step.input["path"]).name: len(step.result.splitlines())
        for step in session.history
    }


# A dead worker keeps its task at least until its last call would time out.
TIMEOUT = timedelta(seconds=5)

app = App(
    agents={"demo.add_line": add_line, "demo.count_lines": count_lines},
    tools=[
        Tool(
            "read_file",
            read_file,
            resources=lambda input: {resource(input["path"]): "shared"},
            tool_class="read_only",
            timeout=TIMEOUT,
        ),
        Tool(
            "write_file",
            write_file,
            resources=lambda input: {resource(input["path"]): "exclusive"},
            tool_class="idempotent",
            timeout=TIMEOUT,
        ),
    ],
    allowed={
        "demo.add_line": ["read_file", "write_file"],
        "demo.count_lines": ["read_file"],
    },
)
