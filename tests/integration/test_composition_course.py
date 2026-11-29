"""Changing a composition's course: extend, update, pause/resume, finish, close with grace."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.client import bearer
from tests.integration.composition_fixtures import code, get_comp, wait_state
from tests.integration.test_composition_end import Run, running

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

LIMIT = {"mode": "ends_by_itself", "time_limit_s": 600, "grace_s": 30}


def iso(v: str) -> datetime:
    return datetime.fromisoformat(v.replace("Z", "+00:00"))


async def _post(run: Run, path: str, token: str, body: dict[str, Any] | None = None
                ) -> httpx.Response:
    return await run.c.post(f"/v1/compositions/{run.cid}{path}", headers=bearer(token),
                            json=body or {})


async def _patch(run: Run, token: str, body: dict[str, Any]) -> httpx.Response:
    return await run.c.patch(f"/v1/compositions/{run.cid}", headers=bearer(token), json=body)


async def _inbox(run: Run, token: str) -> list[dict[str, Any]]:
    r = await run.c.post(f"/v1/sessions/{run.sid}/participants/me/inbox/drain",
                         headers=bearer(token), json={})
    out: list[dict[str, Any]] = r.json()["messages"]
    return out


async def _wait_for(run: Run, token: str, name: str, timeout: float = 5.0
                    ) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        for m in await _inbox(run, token):
            if m["name"] == name:
                return m
        await asyncio.sleep(0.1)
    raise AssertionError(f"no {name}")


async def test_extend_moves_deadline_records_and_notifies(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, end=LIMIT) as run:
        before = (await get_comp(run.c, run.cid, run.alice))["time_limit_at"]
        r = await _post(run, "/extend", run.coord_token, {"add_s": 600})
        assert r.status_code == 200, r.text
        out = r.json()
        assert iso(out["time_limit_at"]) - iso(before) == timedelta(seconds=600)
        assert out["extensions_used"] == 1 and out["definition"]["end"]["time_limit_s"] == 1200
        evt = await run.wait_coord_event("composition.extended")
        assert evt["payload"]["by"] == "coordinator"
        assert evt["payload"]["time_limit_at"] == out["time_limit_at"]
        assert (await run.kinds())[-1] == "composition.extended"
        assert out["changes"][-1]["kind"] == "extend"
        assert out["changes"][-1]["data"]["add_s"] == 600


async def test_extend_bounds_and_count(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, end=LIMIT) as run:
        async def limit_at() -> str:
            return str((await get_comp(run.c, run.cid, run.alice))["time_limit_at"])

        for bad in (59, 3601, "60", True):
            r = await _post(run, "/extend", run.coord_token, {"add_s": bad})
            assert code(r) == (400, "invalid_request"), bad
        for _ in range(3):
            assert (await _post(run, "/extend", run.coord_token, {"add_s": 60})).status_code == 200
        at = await limit_at()
        r = await _post(run, "/extend", run.coord_token, {"add_s": 60})
        assert code(r) == (409, "composition_limit") and "3 extensions" in r.text
        assert await limit_at() == at
        r = await _post(run, "/extend", run.creator, {"add_s": 60})  # the operator's 4th
        assert r.status_code == 200 and r.json()["extensions_used"] == 3
        r = await _patch(run, run.creator, {"end": {"mode": "ends_by_itself",
                                                    "time_limit_s": 86000, "grace_s": 30}})
        assert r.status_code == 200, r.text
        at = await limit_at()
        r = await _post(run, "/extend", run.creator, {"add_s": 3600})
        assert code(r) == (409, "composition_limit") and "86400" in r.text
        assert await limit_at() == at
        r = await _patch(run, run.creator, {"end": {"mode": "ends_by_itself",
                                                    "time_limit_s": None}})
        assert r.status_code == 200 and r.json()["time_limit_at"] is None
        r = await _post(run, "/extend", run.creator, {"add_s": 60})
        assert code(r) == (400, "invalid_request")


async def test_extend_during_grace_cancels_end(tmp_path: Path) -> None:
    end = {"mode": "ends_by_itself", "time_limit_s": 1, "grace_s": 2}
    async with running(tmp_path, team=False, end=end) as run:
        await run.wait_coord_event("composition.time_warning")
        r = await _post(run, "/extend", run.coord_token, {"add_s": 60})
        assert r.status_code == 200, r.text
        assert r.json()["warned_at"] is None
        await asyncio.sleep(3)
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["state"] == "running" and comp["warned_at"] is None


async def test_update_goal_reaches_team(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        assert run.team_token is not None
        await _inbox(run, run.team_token)
        r = await _patch(run, run.coord_token, {"goal": "new goal"})
        assert r.status_code == 200, r.text
        out = r.json()
        assert out["definition"]["goal"] == "new goal" and out["definition_revision"] == 2
        assert "new goal" in out["brief"]
        seen: dict[str, dict[str, Any]] = {}
        for _ in range(50):
            for m in await _inbox(run, run.team_token):
                seen.setdefault(m["name"], m)
            if {"session.purpose_updated", "supervisor.note"} <= set(seen):
                break
            await asyncio.sleep(0.1)
        evt = seen["session.purpose_updated"]
        assert evt["payload"]["purpose"]["instructions"].startswith("new goal")
        note = seen["supervisor.note"]
        assert note["payload"]["kind"] == "note" and "revision 2" in note["payload"]["message"]
        assert out["changes"][-1]["data"] == {"fields": ["goal"], "definition_revision": 2}
        evt = await run.wait_coord_event("composition.updated")
        assert evt["payload"]["fields"] == ["goal"] and evt["payload"]["by"] == "coordinator"
        for bad in ({}, {"title": "x"}, {"goal": ""}):
            r = await _patch(run, run.coord_token, bad)
            assert code(r) == (400, "invalid_request"), bad


async def test_coordinator_cannot_change_end_condition(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, end=LIMIT) as run:
        for end in ({"mode": "stays_active", "time_limit_s": None},
                    {"mode": "ends_by_itself", "time_limit_s": 99999},
                    {"mode": "ends_by_itself", "time_limit_s": 600, "grace_s": 30}):
            r = await _patch(run, run.coord_token, {"end": end})
            assert code(r) == (403, "permission_denied"), end
            r = await _patch(run, run.coord_token, {"goal": "g2", "end": end})
            assert code(r) == (403, "permission_denied")
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["definition"]["end"] == LIMIT and comp["definition"]["goal"] != "g2"
        r = await _patch(run, run.creator, {"end": {"mode": "ends_by_itself",
                                                    "time_limit_s": 1200, "grace_s": 60}})
        assert r.status_code == 200, r.text
        assert r.json()["definition"]["end"]["time_limit_s"] == 1200
        r = await _patch(run, run.creator, {"end": {"mode": "stays_active",
                                                    "time_limit_s": 600}})
        assert code(r) == (400, "invalid_request")  # a time limit needs ends_by_itself


async def test_pause_halts_team_and_resume_continues(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        assert run.team_token is not None
        await _inbox(run, run.team_token)
        await run.coord_inbox()
        r = await _post(run, "/pause", run.coord_token)
        assert r.status_code == 200 and r.json()["paused_by"] == "coordinator"
        assert (await _wait_for(run, run.team_token, "supervisor.note"))["payload"]["kind"] == (
            "halt")
        assert not [m for m in await run.coord_inbox() if m["name"] == "supervisor.note"]
        assert (await _post(run, "/pause", run.coord_token)).json()["paused"] is True
        r = await _post(run, "/resume", run.coord_token)
        assert r.status_code == 200 and r.json()["paused"] is False
        assert (await _wait_for(run, run.team_token, "supervisor.note"))["payload"]["kind"] == (
            "continue")
        kinds = await run.kinds()
        assert "composition.paused" in kinds and "composition.resumed" in kinds


async def test_operator_pause_halts_coordinator_too_and_only_operator_resumes(
        tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        await run.coord_inbox()
        r = await _post(run, "/pause", run.creator)
        assert r.json()["paused_by"] == "operator"
        assert (await run.wait_coord_event("supervisor.note"))["payload"]["kind"] == "halt"
        r = await _post(run, "/resume", run.coord_token)
        assert code(r) == (403, "permission_denied")
        r = await _post(run, "/resume", run.creator)
        assert r.status_code == 200 and r.json()["paused"] is False


async def test_pause_freezes_the_time_limit_clock(tmp_path: Path) -> None:
    end = {"mode": "ends_by_itself", "time_limit_s": 3, "grace_s": 1}
    async with running(tmp_path, team=False, end=end) as run:
        before = iso((await get_comp(run.c, run.cid, run.alice))["time_limit_at"])
        await asyncio.sleep(1)
        await _post(run, "/pause", run.creator)
        await asyncio.sleep(3)
        out = (await _post(run, "/resume", run.creator)).json()
        moved = (iso(out["time_limit_at"]) - before).total_seconds()
        assert 2 <= moved <= 4, moved
        assert out["state"] == "running"
        comp = await wait_state(run.c, run.cid, "ended", run.alice, timeout=8)
        assert comp["ended_reason"] == "time_limit"


async def test_finish_ends_stays_active_with_partial(tmp_path: Path) -> None:
    async with running(tmp_path, team=False,
                       end={"mode": "stays_active", "time_limit_s": None}) as run:
        run.la.reports[run.coord_lid] = b"partial"
        r = await run.c.post(f"/v1/compositions/{run.cid}/report",
                             headers=bearer(run.coord_token),
                             json={"session_id": run.sid, "partial": True, "finish": True})
        assert r.status_code == 200 and r.json()["state"] == "ended"
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["ended_reason"] == "completed" and comp["report"]["partial"] is True


async def test_close_with_grace_asks_coordinator_for_partial(tmp_path: Path) -> None:
    async with running(tmp_path, team=False) as run:
        run.la.reports[run.coord_lid] = b"partial so far"
        r = await run.close_with(2)
        assert r.status_code == 200 and r.json()["closing_at"] is not None
        evt = await run.wait_coord_event("composition.closing")
        assert evt["payload"]["grace_s"] == 2
        comp = await wait_state(run.c, run.cid, "ended", run.alice, timeout=6)
        assert comp["ended_reason"] == "closed"
        assert comp["report"]["declared"] is False and comp["report"]["partial"] is True
        for bad in (0, 3601, "30"):
            r = await run.close_with(bad)  # type: ignore[arg-type]
            assert code(r) == (400, "invalid_request")


async def test_close_with_grace_ends_on_delivery(tmp_path: Path) -> None:
    async with running(tmp_path, team=False,
                       end={"mode": "stays_active", "time_limit_s": None}) as run:
        await run.close_with(30)
        run.la.reports[run.coord_lid] = b"final"
        r = await run.deliver(partial=True)
        assert r.status_code == 200 and r.json()["state"] == "ended"
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["ended_reason"] == "closed" and comp["report"]["declared"] is True


async def test_course_changes_after_end_refused(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, end=LIMIT) as run:
        await run.close()
        for path, body in (("/extend", {"add_s": 60}), ("/pause", {}), ("/resume", {})):
            r = await _post(run, path, run.creator, body)
            assert code(r) == (409, "composition_ended"), path
        r = await _patch(run, run.creator, {"goal": "x"})
        assert code(r) == (409, "composition_ended")
