"""The broker ends composed sessions: report delivery, close, time limit,
coordinator lost, session deleted elsewhere, broker restart."""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.accounts_fixtures import Seeded, seeded_relay
from tests.integration.client import bearer
from tests.integration.composition_fixtures import (
    CompLauncher,
    code,
    comp_def,
    comp_launcher,
    get_comp,
    key,
    wait_state,
)
from tests.integration.harness import relay_subprocess

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

FAST = {"SW_COMPOSITION_MIN_TIME_LIMIT_S": "1", "SW_COMPOSITION_MIN_GRACE_S": "1"}


@dataclass
class Run:
    s: Seeded
    c: httpx.AsyncClient
    la: CompLauncher
    lb: CompLauncher
    cid: str
    sid: str
    creator: str
    coord_lid: str
    coord_token: str
    coord_pid: str
    team_lid: str | None = None
    team_token: str | None = None

    @property
    def alice(self) -> str:
        return self.s.token

    async def deliver(self, partial: bool = False, token: str | None = None,
                      sid: str | None = None) -> httpx.Response:
        return await self.c.post(f"/v1/compositions/{self.cid}/report",
                                 headers=bearer(token or self.coord_token),
                                 json={"session_id": sid or self.sid, "partial": partial})

    async def close(self, token: str | None = None) -> httpx.Response:
        return await self.c.post(f"/v1/compositions/{self.cid}/close",
                                 headers=bearer(token or self.creator))

    async def close_with(self, grace_s: int) -> httpx.Response:
        return await self.c.post(f"/v1/compositions/{self.cid}/close",
                                 headers=bearer(self.creator), json={"grace_s": grace_s})

    async def events(self) -> list[dict[str, Any]]:
        r = await self.c.get("/v1/me/events", headers=bearer(self.alice))
        out: list[dict[str, Any]] = r.json()["events"]
        return out

    async def kinds(self) -> list[str]:
        return [e["kind"] for e in await self.events() if e["kind"].startswith("composition.")]

    async def wait_ended_event(self, timeout: float = 5.0) -> list[str]:
        """The composition events once ``composition.ended`` is among them: the
        state shows ``ended`` before the session is deleted and the event recorded."""
        async with asyncio.timeout(timeout):
            while True:
                kinds = await self.kinds()
                if "composition.ended" in kinds:
                    return kinds
                await asyncio.sleep(0.05)

    async def coord_inbox(self) -> list[dict[str, Any]]:
        r = await self.c.post(f"/v1/sessions/{self.sid}/participants/me/inbox/drain",
                              headers=bearer(self.coord_token), json={})
        assert r.status_code == 200, r.text
        out: list[dict[str, Any]] = r.json()["messages"]
        return out

    async def wait_coord_event(self, name: str, timeout: float = 6.0) -> dict[str, Any]:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            for item in await self.coord_inbox():
                if item["name"] == name:
                    return item
            await asyncio.sleep(0.1)
        raise AssertionError(f"no {name} for the coordinator")


@contextlib.asynccontextmanager
async def running(tmp_path: Path, *, team: bool = True, env: dict[str, str] | None = None,
                  **definition: Any) -> AsyncIterator[Run]:
    """A started composition whose coordinator joined (and launched + joined
    its team member when ``team``)."""
    async with seeded_relay(tmp_path, mode="account", env_extra={**FAST, **(env or {})}) as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token, machine="node-a") as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb:
        d = comp_def(("coord", la), [("obs", lb)], **definition)
        r = await c.post("/v1/compositions", json={"definition": d}, headers=bearer(s.token))
        assert r.status_code == 201, r.text
        out = r.json()
        order = await la.expect("launch")
        joined = await la.join(c, order)
        run = Run(s, c, la, lb, out["composition_id"], out["session_id"], out["creator_token"],
                  order["launch_id"], joined["participant_token"], joined["participant_id"])
        await wait_state(c, run.cid, "running", s.token)
        if team:
            r = await c.post(f"/v1/sessions/{run.sid}/agents", headers=bearer(run.coord_token),
                             json={"task": "watch", "launcher_key": lb.key, "profile_id": "obs"})
            assert r.status_code == 202, r.text
            member = await lb.join(c, await lb.expect("launch"))
            run.team_lid, run.team_token = r.json()["launch_id"], member["participant_token"]
        la.auto_start = lb.auto_start = True
        yield run


async def test_ends_by_itself_on_delivery_stops_every_launched_agent(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        secret = "NONCE-" + hashlib.sha256(run.cid.encode()).hexdigest()[:16]
        body = f"# Report {secret}\nall good".encode()
        run.la.reports[run.coord_lid] = body
        r = await run.deliver()
        assert r.status_code == 200, r.text
        assert r.json()["state"] == "ended"
        report = r.json()["report"]
        assert report["seq"] == 1 and report["declared"] is True and report["partial"] is False
        assert report["sha256"] == hashlib.sha256(body).hexdigest()
        assert report["size"] == len(body) and report["machine"] == "node-a"
        assert report["launch_id"] == run.coord_lid and report["launcher_key"] == run.la.key
        comp = await wait_state(run.c, run.cid, "ended", run.alice)
        assert comp["ended_reason"] == "completed" and comp["report"]["seq"] == 1
        stops = {(await run.la.expect("stop"))["launch_id"],
                 (await run.lb.expect("stop"))["launch_id"]}
        assert stops == {run.coord_lid, run.team_lid}
        r = await run.c.get(f"/v1/sessions/{run.sid}", headers=bearer(run.creator))
        assert r.status_code == 404
        # account events: metadata only
        assert await run.kinds() == ["composition.started", "composition.report_delivered",
                                     "composition.ended"]
        events = await run.events()
        assert secret not in json.dumps(events)
        delivered = next(e for e in events if e["kind"] == "composition.report_delivered")
        assert set(delivered["data"]) == {"composition_id", "session_id", "seq", "partial",
                                          "declared", "size", "sha256", "machine",
                                          "launcher_key", "launch_id"}
        ended = next(e for e in events if e["kind"] == "composition.ended")
        assert ended["data"] == {"composition_id": run.cid, "session_id": run.sid,
                                 "reason": "completed", "report_seq": 1}
        deleted = [e for e in events if e["kind"] == "session.deleted"]
        assert deleted and deleted[-1]["data"]["by"] == "composition"
        # delivering after the end: the coordinator's token is gone with its session
        r = await run.deliver()
        assert code(r) == (404, "composition_not_found")
        # nothing about the report text ever reached the broker
        assert secret not in json.dumps(await get_comp(run.c, run.cid, run.alice))


async def test_stays_active_keeps_session_until_close(tmp_path: Path) -> None:
    async with running(tmp_path, end={"mode": "stays_active", "time_limit_s": None}) as run:
        run.la.reports[run.coord_lid] = b"first"
        r = await run.deliver()
        assert r.status_code == 200 and r.json()["state"] == "report_delivered"
        assert await run.la.no_frame("stop", wait=1.0)
        run.la.reports[run.coord_lid] = b"second version"
        r = await run.deliver(partial=True)
        assert r.json()["report"]["seq"] == 2 and r.json()["report"]["partial"] is True
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["state"] == "report_delivered" and comp["report"]["size"] == 14
        r = await run.close(token=run.coord_token)  # the coordinator cannot close
        assert code(r) == (403, "permission_denied")
        r = await run.close()
        assert r.status_code == 200, r.text
        assert r.json()["state"] == "ended" and r.json()["ended_reason"] == "closed"
        assert (await run.la.expect("stop"))["reason"] == "session_ended"
        r = await run.close()
        assert r.status_code == 200 and r.json()["ended_reason"] == "closed"
        r = await run.close(token=run.alice)
        assert r.status_code == 200
        kinds = await run.kinds()
        assert kinds.count("composition.ended") == 1
        assert kinds.count("composition.report_delivered") == 2


async def test_time_limit_warns_coordinator_then_ends_after_grace(tmp_path: Path) -> None:
    end = {"mode": "ends_by_itself", "time_limit_s": 2, "grace_s": 1}
    async with running(tmp_path, team=False, end=end) as run:
        evt = await run.wait_coord_event("composition.time_warning")
        assert evt["payload"]["grace_s"] == 1 and evt["payload"]["composition_id"] == run.cid
        assert evt["payload"]["ends_at"].endswith("Z")
        comp = await wait_state(run.c, run.cid, "ended", run.alice, timeout=5)
        assert comp["ended_reason"] == "time_limit" and comp["warned_at"] is not None
        assert comp["report"] is None
        assert await run.wait_ended_event() == [
            "composition.started", "composition.time_warning", "composition.ended"]


async def test_time_limit_records_undeclared_partial_report(tmp_path: Path) -> None:
    end = {"mode": "ends_by_itself", "time_limit_s": 1, "grace_s": 1}
    async with running(tmp_path, team=False, end=end) as run:
        run.la.reports[run.coord_lid] = b"half done"
        comp = await wait_state(run.c, run.cid, "ended", run.alice, timeout=6)
        assert comp["ended_reason"] == "time_limit"
        assert comp["report"]["declared"] is False and comp["report"]["partial"] is True
        assert comp["report"]["size"] == 9


async def test_deliver_during_grace_ends_once(tmp_path: Path) -> None:
    end = {"mode": "ends_by_itself", "time_limit_s": 1, "grace_s": 2}
    async with running(tmp_path, team=False, end=end) as run:
        await run.wait_coord_event("composition.time_warning")
        run.la.reports[run.coord_lid] = b"partial"
        r = await run.deliver(partial=True)
        assert r.status_code == 200 and r.json()["state"] == "ended"
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["ended_reason"] == "completed" and comp["report"]["partial"] is True
        await asyncio.sleep(3)  # past the grace deadline
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["ended_reason"] == "completed" and comp["report"]["seq"] == 1
        assert (await run.kinds()).count("composition.ended") == 1


async def test_close_racing_deliver_single_end(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        run.la.reports[run.coord_lid] = b"done"
        res = await asyncio.gather(run.deliver(), run.close())
        statuses = sorted(r.status_code for r in res)
        assert statuses in ([200, 200], [200, 409]), [r.text for r in res]
        comp = await wait_state(run.c, run.cid, "ended", run.alice)
        assert comp["ended_reason"] in ("completed", "closed")
        assert (await run.kinds()).count("composition.ended") == 1


async def test_deliver_refusals(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        assert run.team_token is not None
        r = await run.deliver(token=run.team_token)
        assert code(r) == (403, "permission_denied")
        r = await run.deliver(token=run.creator)
        assert code(r) == (403, "permission_denied")
        r = await run.deliver()  # no file written yet
        assert code(r) == (409, "report_missing")
        run.la.report_errors[run.coord_lid] = "report_unsafe"
        r = await run.deliver()
        assert code(r) == (409, "report_missing") and "unsafe" in r.json()["error"]["message"]
        del run.la.report_errors[run.coord_lid]
        r = await run.deliver(sid="00000000-0000-0000-0000-000000000000")
        assert code(r) == (404, "composition_not_found")
        r = await run.c.post(f"/v1/compositions/{run.cid}/report",
                             headers=bearer(run.coord_token), json={"partial": "yes"})
        assert code(r) == (400, "invalid_request")
        r = await run.c.post(f"/v1/compositions/{run.cid}/close", headers=bearer(run.creator),
                             json={"x": 1})
        assert code(r) == (400, "invalid_request")
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["state"] == "running" and comp["report"] is None
        # the coordinator's machine drops: launcher_offline
        await run.la.close()
        run.la.reports[run.coord_lid] = b"x"
        r = await run.deliver()
        assert code(r) == (409, "launcher_offline")


async def test_coordinator_launch_failure_ends_composition(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token) as la:
        r = await c.post("/v1/compositions", json={"definition": comp_def(("coord", la))},
                         headers=bearer(s.token))
        cid = r.json()["composition_id"]
        order = await la.expect("launch")
        await la.send({"type": "launch_result", "launch_id": order["launch_id"],
                       "status": "failed", "error": "runtime_unavailable"})
        comp = await wait_state(c, cid, "ended", s.token)
        assert comp["ended_reason"] == "coordinator_failed"


async def test_coordinator_stopped_ends_only_ends_by_itself(tmp_path: Path) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    async with running(tmp_path / "a", team=False) as run:
        await run.la.send({"type": "stopped", "launch_id": run.coord_lid, "reason": "idle_limit"})
        comp = await wait_state(run.c, run.cid, "ended", run.alice)
        assert comp["ended_reason"] == "coordinator_gone"
    async with running(tmp_path / "b", team=False,
                       end={"mode": "stays_active", "time_limit_s": None}) as run:
        await run.la.send({"type": "stopped", "launch_id": run.coord_lid, "reason": "idle_limit"})
        comp = await run_until(run, lambda x: x["coordinator"]["status"] == "stopped")
        assert comp["state"] == "running"
        await asyncio.sleep(0.5)
        assert (await get_comp(run.c, run.cid, run.alice))["state"] == "running"


async def run_until(run: Run, check: Any, timeout: float = 5.0) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        comp = await get_comp(run.c, run.cid, run.alice)
        if check(comp):
            return comp
        assert asyncio.get_running_loop().time() < deadline, comp
        await asyncio.sleep(0.05)


async def test_session_deleted_elsewhere_ends_composition(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        r = await run.c.delete(f"/v1/sessions/{run.sid}", headers=bearer(run.creator))
        assert r.status_code == 200
        comp = await wait_state(run.c, run.cid, "ended", run.alice)
        assert comp["ended_reason"] == "session_ended"
        assert (await run.wait_ended_event()).count("composition.ended") == 1


async def test_restart_marks_live_compositions_ended(tmp_path: Path) -> None:
    db = str(tmp_path / "restart.db")
    async with relay_subprocess(persistence_db_path=db) as base, \
            httpx.AsyncClient(base_url=base) as c, \
            comp_launcher(base, key(1)) as la:
        r = await c.post("/v1/compositions", json={"definition": comp_def(("coord", la))})
        assert r.status_code == 201, r.text
        out = r.json()
        # joined: the launcher's disconnect at teardown leaves it to the reconnect grace
        await la.join(c, await la.expect("launch"))
        await wait_state(c, out["composition_id"], "running", out["creator_token"])
    async with relay_subprocess(persistence_db_path=db) as base, \
            httpx.AsyncClient(base_url=base) as c2:
        comp = await get_comp(c2, out["composition_id"], out["creator_token"])
        assert (comp["state"], comp["ended_reason"]) == ("ended", "broker_restarted")
        r = await c2.post(f"/v1/compositions/{out['composition_id']}/close",
                          headers=bearer(out["creator_token"]))
        assert r.status_code == 200 and r.json()["ended_reason"] == "broker_restarted"
