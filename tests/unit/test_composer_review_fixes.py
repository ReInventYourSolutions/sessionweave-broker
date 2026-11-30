"""Final-review fixes: enforcement without the DB, coordinator matching and
join rule, member-stop budget, question cap, stopping a joining member."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from sessionweave import composition_actions as actions
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.supervisor import NoteRateLimiter
from sessionweave.tools import session_join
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


def _break_writes(deps: Any, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Make every composition write raise; returns the attempt counter."""
    calls: list[int] = []

    async def boom(c: Any) -> None:
        calls.append(1)
        raise OSError("disk full")

    monkeypatch.setattr(deps.compositions.store, "update", boom)
    return calls


async def test_end_does_not_depend_on_the_db_write(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1)))
        cid, sid = out["composition_id"], out["session_id"]
        c = mgr._live[cid]
        store = mgr.store
        assert store is not None
        real_update = store.update
        calls = _break_writes(deps, monkeypatch)
        await mgr._end(c, "closed")
        assert calls and c.state == "ended"
        assert deps.registry.get(sid) is None  # the session was deleted anyway
        assert [f["launch_id"] for f in conn.frames("stop")] == [out["coordinator_launch_id"]]
        assert cid not in mgr._live and cid in mgr._unsaved
        # the write comes back later
        monkeypatch.setattr(store, "update", real_update)
        assert await mgr.flush_unsaved() is True
        row = await store.get(cid)
        assert row is not None and (row.state, row.ended_reason) == ("ended", "closed")
        assert await store.count_live("") == 0


async def test_time_warning_arms_the_grace_end_even_if_the_write_fails(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), time_limit_s=1, grace_s=1))
        c = mgr._live[out["composition_id"]]
        _break_writes(deps, monkeypatch)
        await asyncio.sleep(2.4)
        assert c.warned_at_ms is not None
        assert (c.state, c.ended_reason) == ("ended", "time_limit")
        assert deps.registry.get(out["session_id"]) is None


async def test_operator_join_never_takes_the_coordinator_role(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1)))
        operator = await session_join(deps, FakeHandle(), {
            "session_id": out["session_id"], "join_token": out["creator_token"], "role": "op"})
        assert operator["coordinator_id"] is None
        (order,) = conn.frames("launch")
        joined = await join_order(deps, order)
        await settle()
        assert joined["coordinator_id"] == joined["participant_id"]
        c = mgr._live[out["composition_id"]]
        assert c.state == "running" and c.coordinator["participant_id"] == joined[
            "participant_id"]
        assert c.coordinator["launch_id"] == out["coordinator_launch_id"]
        assert c.coordinator["status"] == "joined"


async def test_coordinator_member_actions_use_the_order_budget(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        mgr.order_limiter = NoteRateLimiter(per_minute=1, per_hour=100)
        conn = register(deps, 1, prof("coord", coordinator=True), prof("obs", max_instances=5))
        out = await start(deps, definition(key(1)))
        (order,) = conn.frames("launch")
        coord = (await join_order(deps, order))["participant_token"]
        await settle()
        sess = deps.registry.get(out["session_id"])
        assert sess is not None
        from sessionweave.tools import agents_launch

        lids = []
        for _ in range(2):
            r = await agents_launch(deps, out["session_id"], coord,
                                    {"task": "t", "launcher_key": key(1), "profile_id": "obs"},
                                    broker_url=None)
            lids.append(r["launch_id"])
        cid = out["composition_id"]
        await actions.member_stop(mgr, cid, lids[0], coord, ORIGIN)
        for call in (actions.member_stop(mgr, cid, lids[1], coord, ORIGIN),
                     actions.member_restart(mgr, cid, lids[1], coord, ORIGIN),
                     actions.member_replace(mgr, cid, lids[1], coord, ORIGIN,
                                            launcher_key=key(1), profile_id="obs")):
            with pytest.raises(ToolError) as e:
                await call
            assert e.value.code is ErrorCode.RATE_LIMITED
        # the operator is not limited by the coordinator's budget
        await actions.member_stop(mgr, cid, lids[1], out["creator_token"], ORIGIN)


async def test_questions_per_hour_cap(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        mgr = deps.compositions
        mgr.min_question_s = 1
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1)))
        (order,) = conn.frames("launch")
        coord = (await join_order(deps, order))["participant_token"]
        await settle()
        cid, creator = out["composition_id"], out["creator_token"]
        for _ in range(actions.QUESTIONS_PER_HOUR):
            q = await actions.ask(mgr, cid, coord, ORIGIN, text="?")
            await actions.answer(mgr, cid, q["question_id"], creator, ORIGIN, answer="ok")
        with pytest.raises(ToolError) as e:
            await actions.ask(mgr, cid, coord, ORIGIN, text="?")
        assert e.value.code is ErrorCode.COMPOSITION_LIMIT and "per hour" in e.value.message


async def test_stopping_a_joining_member_removes_it_once_joined(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from sessionweave.session import Session

    async with core(tmp_path) as deps:
        conn = register(deps, 1, prof("coord", coordinator=True), prof("obs"))
        out = await start(deps, definition(key(1)))
        sid = out["session_id"]
        sess = deps.registry.get(sid)
        assert sess is not None
        from sessionweave.access import Principal

        member = await deps.launches.launch(
            sess, Principal("creator"), {"task": "t", "launcher_key": key(1),
                                         "profile_id": "obs"},
            broker_url=None, owner_name=None)
        lid = member["launch_id"]
        order = next(f for f in conn.frames("launch") if f["launch_id"] == lid)
        original_join = Session.join

        async def join_then_stop(self: Session, *a: Any, **kw: Any) -> Any:
            lch = deps.launches.stop(sid, lid, "stopped_by_coordinator")
            assert lch.status in ("pending", "started")  # still joining: deferred
            return await original_join(self, *a, **kw)

        monkeypatch.setattr(Session, "join", join_then_stop)
        joined = await join_order(deps, order)
        await settle()
        lch = deps.launches.get(lid)
        assert lch is not None and lch.status == "stopped"
        assert joined["participant_id"] not in sess._participants
        assert lid in [f["launch_id"] for f in conn.frames("stop")]
