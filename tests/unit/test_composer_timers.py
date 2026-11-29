"""CompositionManager end path, timers and retention (in-process)."""
from __future__ import annotations

import asyncio
from pathlib import Path

from tests.unit.composer_harness import (
    ORIGIN,
    core,
    definition,
    join_order,
    key,
    prof,
    register,
    settle,
    start,
)
from tests.unit.fakes import FakeHandle


async def test_end_is_idempotent_and_cancels_timers(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=1, grace_s=1))
        cid = out["composition_id"]
        assert len(mgr._timers[cid]) == 1
        c = mgr._live[cid]
        await asyncio.gather(mgr._end(c, "closed"), mgr._end(c, "completed"))
        assert (c.state, c.ended_reason) == ("ended", "closed")
        assert cid not in mgr._timers and cid not in mgr._live
        version = c.version
        await mgr._end(c, "time_limit")
        assert c.version == version
        await asyncio.sleep(1.3)  # the warning would have fired by now
        assert c.warned_at_ms is None
        assert deps.registry.get(out["session_id"]) is None
        assert [f["launch_id"] for f in conn.frames("stop")] == [out["coordinator_launch_id"]]


async def test_time_limit_warns_then_ends_with_undeclared_report(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=1, grace_s=1))
        (order,) = conn.frames("launch")
        handle = FakeHandle()
        await join_order(deps, order, handle)
        await settle()
        conn.reports[order["launch_id"]] = b"half"
        await asyncio.sleep(1.3)
        c = mgr._live[out["composition_id"]]
        assert c.warned_at_ms is not None and c.state == "running"
        warnings = [p for n, p in handle.sent if n == "composition.time_warning"]
        assert len(warnings) == 1 and warnings[0]["grace_s"] == 1
        await asyncio.sleep(1.2)
        assert c.state == "ended" and c.ended_reason == "time_limit"
        assert c.report is not None and (c.report.declared, c.report.partial, c.report.size) == (
            False, True, 4)


async def test_prune_deletes_only_ended_older_than_retention(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        register(deps, 1, prof("coord", coordinator=True, max_instances=5))
        old = await start(deps, definition(key(1)))
        new = await start(deps, definition(key(1)))
        live = await start(deps, definition(key(1)))
        for out in (old, new):
            await mgr._end(mgr._live[out["composition_id"]], "closed")
        store = mgr.store
        assert store is not None
        c = await store.get(old["composition_id"])
        assert c is not None
        c.ended_at_ms = mgr.clock_ms() - 31 * 86_400_000
        await store.update(c)
        assert await mgr.prune() == 1
        assert await store.get(old["composition_id"]) is None
        assert await store.get(new["composition_id"]) is not None
        assert await store.get(live["composition_id"]) is not None


async def test_recover_on_startup_ends_live_ones(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1)))
        store = mgr.store
        assert store is not None
        mgr._live.clear()  # a new process: nothing in RAM
        assert await mgr.recover_on_startup() == 1
        c = await store.get(out["composition_id"])
        assert c is not None and (c.state, c.ended_reason) == ("ended", "broker_restarted")
        assert await mgr.recover_on_startup() == 0
        view = await mgr.get(out["composition_id"], out["creator_token"], ORIGIN)
        assert view["state"] == "ended" and "questions" not in view
