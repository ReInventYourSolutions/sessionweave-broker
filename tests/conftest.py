"""Diagnostics for a rare hang: a test's teardown (TestClient shutting the app's
lifespan down) once waited forever with an idle event loop. If a teardown runs
longer than ``SW_TEST_TEARDOWN_DUMP_S`` (default 60 s), print every pending
asyncio task with its stack, so the next occurrence names what it waits on."""
from __future__ import annotations

import asyncio
import gc
import io
import os
import sys
import threading
from collections.abc import Iterator

import pytest


def _dump_pending_tasks(nodeid: str) -> None:
    out = io.StringIO()
    out.write(f"\n##### slow teardown of {nodeid}: pending asyncio tasks #####\n")
    for obj in gc.get_objects():
        if isinstance(obj, asyncio.AbstractEventLoop) and obj.is_running():
            try:
                tasks = asyncio.all_tasks(obj)
            except RuntimeError as exc:  # set changed while iterating
                out.write(f"(could not list tasks: {exc})\n")
                continue
            for task in tasks:
                out.write(f"\n=== {task!r}\n")
                task.print_stack(file=out)
    stream = sys.__stderr__ or sys.stderr  # past pytest's capture
    stream.write(out.getvalue())
    stream.flush()


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_teardown(item: pytest.Item) -> Iterator[None]:
    delay = float(os.environ.get("SW_TEST_TEARDOWN_DUMP_S", "60"))
    timer = threading.Timer(delay, _dump_pending_tasks, args=(item.nodeid,))
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()
