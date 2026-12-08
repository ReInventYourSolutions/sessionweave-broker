"""A cancelled write transaction must surface as ``CancelledError`` and leave
no transaction open, so the lifespan can cancel the sweep loop mid-tick.

Regression: the sweep loop's first tick runs at startup and prunes
compositions in a ``BEGIN IMMEDIATE ... COMMIT`` block. When the lifespan
cancelled it while ``COMMIT`` was in flight, the COMMIT still ran on the
aiosqlite thread, the ``except BaseException`` handler's ROLLBACK then raised
``OperationalError: cannot rollback - no transaction is active``, which
replaced the ``CancelledError``; the loop logged it as a failed tick and went
to sleep for the whole interval, so ``await sweep_task`` hung the shutdown.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from sessionweave.compositions import CompositionStore
from sessionweave.config import load_deployment_defaults
from sessionweave.connections import ConnectionManager
from sessionweave.machines import MachineStore
from sessionweave.persistence import PersistenceStore
from sessionweave.registry import SessionRegistry


@pytest_asyncio.fixture
async def store(tmp_path: Path):
    s = PersistenceStore(str(tmp_path / "tx.db"))
    await s.init(pool_size=1)
    yield s
    await s.close()


def _cancel_on(store: PersistenceStore, sql: str, task: Callable[[], asyncio.Task[Any]]) -> None:
    """Cancel ``task()`` the moment the write connection is asked to run ``sql``
    (the statement is still queued, as when a cancel lands on its await)."""
    conn = store._write_conn
    assert conn is not None
    orig = conn.execute
    fired = [False]

    def execute(stmt: str, *args: Any) -> Any:
        if stmt == sql and not fired[0]:
            fired[0] = True
            task().cancel()
        return orig(stmt, *args)

    conn.execute = execute  # type: ignore[method-assign]


async def _no_open_tx(store: PersistenceStore) -> None:
    conn = store._write_conn
    assert conn is not None
    # Drain whatever the cancelled block left queued on the worker thread.
    await conn.execute("SELECT 1")
    assert not conn.in_transaction


def _registry(store: PersistenceStore) -> SessionRegistry:
    return SessionRegistry(
        defaults=load_deployment_defaults({}), connections=ConnectionManager(),
        metrics=None, firehose=None, store=store,
    )


async def test_sweep_loop_ends_when_cancelled_during_tick_commit(store) -> None:
    compositions = CompositionStore(store)

    async def tick(now_ms: int) -> None:
        await compositions.prune(now_ms)

    loop = asyncio.create_task(_registry(store).sweep_expired_loop(
        interval_seconds=3600, safety_seconds=0, on_tick=tick))
    _cancel_on(store, "COMMIT", lambda: loop)
    await asyncio.wait({loop}, timeout=5)
    assert loop.done(), "the sweep loop kept running after it was cancelled"
    await _no_open_tx(store)


async def test_sweep_loop_ends_when_a_tick_masks_the_cancel(store) -> None:
    """Safety net: a tick that turns the cancel into an ordinary error does
    not keep the loop alive for another interval."""

    async def tick(now_ms: int) -> None:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            raise RuntimeError("masked") from None

    loop = asyncio.create_task(_registry(store).sweep_expired_loop(
        interval_seconds=3600, safety_seconds=0, on_tick=tick))
    await asyncio.sleep(0.05)
    loop.cancel()
    await asyncio.wait({loop}, timeout=5)
    assert loop.done(), "the sweep loop kept running after it was cancelled"


Op = Callable[[PersistenceStore], Coroutine[Any, Any, object]]


async def _compositions_prune(s: PersistenceStore) -> object:
    return await CompositionStore(s).prune(10**15)


async def _machines_forget(s: PersistenceStore) -> object:
    await MachineStore(s).forget_account("acc_x")
    return None


async def _delete_session(s: PersistenceStore) -> object:
    await s.delete_session("sid-x")
    return None


@pytest.mark.parametrize("op", [_compositions_prune, _machines_forget, _delete_session])
@pytest.mark.parametrize("sql", ["BEGIN", "DELETE", "COMMIT"])
async def test_cancelled_write_tx_raises_cancelled_and_leaves_no_tx(
    store, op: Op, sql: str,
) -> None:
    conn = store._write_conn
    assert conn is not None
    orig = conn.execute
    hit = [False]
    task: asyncio.Task[object] | None = None

    def execute(stmt: str, *args: Any) -> Any:
        if not hit[0] and stmt.startswith(sql):
            hit[0] = True
            assert task is not None
            task.cancel()
        return orig(stmt, *args)

    conn.execute = execute
    task = asyncio.create_task(op(store))
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert hit[0] and task.cancelled()
    conn.execute = orig
    await _no_open_tx(store)
    await op(store)  # the next write transaction starts cleanly
