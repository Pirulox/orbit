import asyncio
import sys
from collections.abc import Coroutine
from typing import Any


def run[T](main: Coroutine[Any, Any, T]) -> T:
    """Like ``asyncio.run``, but with an event loop psycopg supports on Windows."""
    factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None
    return asyncio.run(main, loop_factory=factory)
