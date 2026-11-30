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


async def test_resume_restarts_grace_in_full(tmp_path: Path) -> None:
    from sessionweave import composition_actions as actions

    async with core(tmp_path) as deps:
        mgr = deps.compositions
        register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=1, grace_s=2))
        cid, creator = out["composition_id"], out["creator_token"]
        c = mgr._live[cid]
        await asyncio.sleep(1.2)
        assert c.warned_at_ms is not None
        await actions.pause(mgr, cid, creator, ORIGIN)
        await asyncio.sleep(2.2)  # past the original grace end: paused, nothing ends
        assert c.state != "ended"
        await actions.resume(mgr, cid, creator, ORIGIN)
        await asyncio.sleep(1.5)  # the grace restarted in full (2 s)
        assert c.state != "ended"
        await asyncio.sleep(1.0)
        assert (c.state, c.ended_reason) == ("ended", "time_limit")


async def test_extend_and_pause_idempotent_under_lock(tmp_path: Path) -> None:
    from sessionweave import composition_actions as actions

    async with core(tmp_path) as deps:
        mgr = deps.compositions
        register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=600, grace_s=30))
        cid, creator = out["composition_id"], out["creator_token"]
        c = mgr._live[cid]
        at = c.time_limit_at_ms
        assert at is not None
        await asyncio.gather(*(actions.extend(mgr, cid, creator, ORIGIN, add_s=60)
                               for _ in range(5)))
        assert c.time_limit_at_ms == at + 300_000 and c.definition.time_limit_s == 900
        assert c.extensions_used == 0  # the operator's extensions are not counted
        await asyncio.gather(*(actions.pause(mgr, cid, creator, ORIGIN) for _ in range(3)))
        assert c.paused_by == "operator" and cid not in mgr._timers
        changes = await mgr.store.changes(cid)  # type: ignore[union-attr]
        assert [x["kind"] for x in changes].count("pause") == 1
        await asyncio.gather(*(actions.resume(mgr, cid, creator, ORIGIN) for _ in range(3)))
        assert c.paused_by is None and len(mgr._timers[cid]) == 1


async def _coordinator(deps: object, conn: object) -> str:
    (order,) = conn.frames("launch")  # type: ignore[attr-defined]
    joined = await join_order(deps, order)  # type: ignore[arg-type]
    await settle()
    token: str = joined["participant_token"]
    return token


async def test_coordinator_pause_never_moves_the_deadline(tmp_path: Path) -> None:
    from sessionweave import composition_actions as actions

    async with core(tmp_path) as deps:
        mgr = deps.compositions
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=1, grace_s=1))
        cid = out["composition_id"]
        coord = await _coordinator(deps, conn)
        c = mgr._live[cid]
        at = c.time_limit_at_ms
        await actions.pause(mgr, cid, coord, ORIGIN)
        assert c.paused_by == "coordinator" and len(mgr._timers[cid]) == 1
        await asyncio.sleep(1.3)
        assert c.warned_at_ms is not None  # the warning came on time, paused or not
        await actions.resume(mgr, cid, coord, ORIGIN)
        assert c.time_limit_at_ms == at and c.paused_total_ms == 0
        await asyncio.sleep(1.0)
        assert (c.state, c.ended_reason) == ("ended", "time_limit")


async def test_operator_pause_shifts_the_deadline_and_takes_over(tmp_path: Path) -> None:
    from sessionweave import composition_actions as actions

    async with core(tmp_path) as deps:
        mgr = deps.compositions
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=600, grace_s=30))
        cid, creator = out["composition_id"], out["creator_token"]
        coord = await _coordinator(deps, conn)
        c = mgr._live[cid]
        at = c.time_limit_at_ms
        assert at is not None
        await actions.pause(mgr, cid, coord, ORIGIN)
        await actions.pause(mgr, cid, creator, ORIGIN)  # the operator takes over
        assert c.paused_by == "operator" and cid not in mgr._timers
        await asyncio.sleep(0.5)
        await actions.resume(mgr, cid, creator, ORIGIN)
        assert c.time_limit_at_ms is not None and c.time_limit_at_ms - at >= 400


async def test_coordinator_update_pause_resume_use_the_order_budget(tmp_path: Path) -> None:
    import pytest

    from sessionweave import composition_actions as actions
    from sessionweave.errors import ErrorCode, ToolError
    from sessionweave.supervisor import NoteRateLimiter

    async with core(tmp_path) as deps:
        mgr = deps.compositions
        mgr.order_limiter = NoteRateLimiter(per_minute=3, per_hour=100)
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1)))
        cid, creator = out["composition_id"], out["creator_token"]
        coord = await _coordinator(deps, conn)
        await actions.update(mgr, cid, coord, ORIGIN, {"goal": "g2"})
        await actions.pause(mgr, cid, coord, ORIGIN)
        await actions.resume(mgr, cid, coord, ORIGIN)
        for call in (actions.update(mgr, cid, coord, ORIGIN, {"goal": "g3"}),
                     actions.pause(mgr, cid, coord, ORIGIN)):
            with pytest.raises(ToolError) as e:
                await call
            assert e.value.code is ErrorCode.RATE_LIMITED
        c = mgr._live[cid]
        assert c.definition.goal == "g2" and c.paused_by is None
        await actions.update(mgr, cid, creator, ORIGIN, {"goal": "g4"})  # the operator's
        assert c.definition.goal == "g4"
