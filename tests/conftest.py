"""Diagnostics for a rare hang: pytest in CI has stopped making progress with an
idle event loop (seen in a TestClient teardown locally, mid-suite on CI). If one
test (setup, call and teardown) runs longer than ``SW_TEST_HANG_DUMP_S``
(default 120 s), print every thread's stack and every pending asyncio task, so
the next occurrence names what it waits on."""
from __future__ import annotations

import asyncio
import contextlib
import faulthandler
import gc
import io
import os
import sys
import threading
from collections.abc import Iterator
from typing import TextIO

import pytest


def _dump_pending_tasks(item: pytest.Item) -> None:
    capman = item.config.pluginmanager.getplugin("capturemanager")
    ctx = capman.global_and_fixture_disabled() if capman else contextlib.nullcontext()
    with ctx:  # pytest captures fd 2 too: suspend it so the dump reaches the log
        _dump(item.nodeid, sys.stderr)


def _dump(nodeid: str, stream: TextIO) -> None:
    out = io.StringIO()
    stream.write(f"\n##### {nodeid} is slow: thread stacks #####\n")
    stream.flush()
    faulthandler.dump_traceback(file=stream, all_threads=True)
    out.write(f"\n##### {nodeid} is slow: pending asyncio tasks #####\n")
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
    stream.write(out.getvalue())
    stream.flush()


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item: pytest.Item) -> Iterator[None]:
    delay = float(os.environ.get("SW_TEST_HANG_DUMP_S", "120"))
    timer = threading.Timer(delay, _dump_pending_tasks, args=(item,))
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()
