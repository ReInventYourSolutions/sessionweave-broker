"""The coordinator and the operator manage the team: stop, restart, replace, orders."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.client import bearer
from tests.integration.composition_fixtures import code, comp_def, comp_launcher, get_comp, key
from tests.integration.test_composition_end import Run, running

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _post(run: Run, path: str, token: str, body: dict[str, Any] | None = None
                ) -> httpx.Response:
    return await run.c.post(f"/v1/compositions/{run.cid}{path}", headers=bearer(token),
                            json=body or {})


async def _member_pid(run: Run) -> str:
    comp = await get_comp(run.c, run.cid, run.alice)
    pid: str = comp["team"][0]["participant_id"]
    return pid


async def test_coordinator_stops_a_joined_member(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        r = await _post(run, f"/members/{run.team_lid}/stop", run.coord_token,
                        {"reason": "stuck"})
        assert r.status_code == 200, r.text
        assert r.json() == {"launch_id": run.team_lid, "status": "stopped"}
        assert (await run.lb.expect("stop"))["launch_id"] == run.team_lid
        comp = await get_comp(run.c, run.cid, run.alice)
        last = comp["changes"][-1]
        assert (last["by"], last["kind"], last["data"]) == (
            "coordinator", "member_stop", {"launch_id": run.team_lid})
        assert "stuck" not in json.dumps(comp["changes"])
        assert comp["team"][0]["status"] == "stopped"
        changed = [e for e in await run.events() if e["kind"] == "composition.member_changed"]
        assert changed[-1]["data"] == {
            "composition_id": run.cid, "session_id": run.sid, "by": "coordinator",
            "action": "stop", "launch_id": run.team_lid, "new_launch_id": None,
            "profile_id": "obs", "machine": "node-b"}


async def test_restart_and_replace(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        r = await _post(run, f"/members/{run.team_lid}/restart", run.coord_token)
        assert r.status_code == 200, r.text
        out = r.json()
        assert (await run.lb.expect("stop"))["launch_id"] == run.team_lid
        order = await run.lb.expect("launch")
        assert out["stopped"] == run.team_lid and order["profile_id"] == "obs"
        assert order["task"] == "watch"  # the original task
        assert out["launch"]["launch_id"] == order["launch_id"] != run.team_lid
        # restart with a new task, addressed by participant id once joined
        member = await run.lb.join(run.c, order)
        r = await _post(run, f"/members/{member['participant_id']}/restart", run.coord_token,
                        {"task": "new task"})
        assert r.status_code == 200, r.text
        order2 = await run.lb.expect("launch")
        assert order2["task"] == "new task"
        # replace with another agent of an owner machine (not in the original team)
        r = await _post(run, f"/members/{order2['launch_id']}/replace", run.coord_token,
                        {"launcher_key": run.la.key, "profile_id": "obs2"})
        assert r.status_code == 200, r.text
        order3 = await run.la.expect("launch")
        assert order3["profile_id"] == "obs2" and order3["task"] == "new task"
        kinds = [c["kind"] for c in (await get_comp(run.c, run.cid, run.alice))["changes"]]
        assert kinds == ["member_restart", "member_restart", "member_replace"]


async def test_replace_refused_slot_reports_error_after_stop(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        # a plain session of alice takes the only slot of node-b/busy
        made = (await run.c.post("/v1/sessions", json={}, headers=bearer(run.alice))).json()
        r = await run.c.post(f"/v1/sessions/{made['session_id']}/agents",
                             headers=bearer(made["creator_token"]),
                             json={"task": "t", "launcher_key": run.lb.key, "profile_id": "busy"})
        assert r.status_code == 202
        await run.lb.expect("launch")
        r = await _post(run, f"/members/{run.team_lid}/replace", run.coord_token,
                        {"launcher_key": run.lb.key, "profile_id": "busy"})
        assert code(r) == (409, "no_free_slot")
        assert (await run.lb.expect("stop"))["launch_id"] == run.team_lid
        last = (await get_comp(run.c, run.cid, run.alice))["changes"][-1]
        assert last["kind"] == "member_replace" and last["data"]["new_launch_id"] is None


async def test_member_tools_refuse_foreign_and_self_targets(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        other = (await run.c.post("/v1/sessions", json={}, headers=bearer(run.alice))).json()
        r = await run.c.post(f"/v1/sessions/{other['session_id']}/agents",
                             headers=bearer(other["creator_token"]),
                             json={"task": "t", "launcher_key": run.lb.key, "profile_id": "obs2"})
        other_lid = r.json()["launch_id"]
        for target in (run.coord_lid, other_lid, "lch_0000000000000000", run.coord_pid):
            r = await _post(run, f"/members/{target}/stop", run.coord_token)
            assert code(r) == (404, "launch_not_found"), target
        assert run.team_token is not None
        r = await _post(run, f"/members/{run.team_lid}/stop", run.team_token)
        assert code(r) == (403, "permission_denied")
        # another composition's id with this coordinator's token, and a supervisor token
        second = (await run.c.post("/v1/compositions", json={"definition": comp_def(
            ("coord", run.la))}, headers=bearer(run.alice))).json()
        r = await run.c.post(f"/v1/compositions/{second['composition_id']}/members/"
                             f"{run.team_lid}/stop", headers=bearer(run.coord_token), json={})
        assert code(r) == (404, "composition_not_found")
        sup = (await run.c.post(f"/v1/sessions/{run.sid}/supervisor-tokens",
                                headers=bearer(run.creator))).json()["supervisor_token"]
        r = await _post(run, f"/members/{run.team_lid}/stop", sup)
        assert code(r) == (404, "composition_not_found")
        # nothing was stopped
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["team"][0]["status"] == "joined" and comp["changes"] == []


async def test_coordinator_launches_only_on_owner_machines(tmp_path: Path) -> None:
    async with running(tmp_path) as run, \
            comp_launcher(run.s.base, key(7), token=run.s.other_token, machine="bobs") as lbob:
        r = await run.c.post(f"/v1/sessions/{run.sid}/agents", headers=bearer(run.coord_token),
                             json={"task": "t", "launcher_id": lbob.launcher_id,
                                   "profile_id": "obs"})
        assert code(r) == (404, "profile_not_found")
        r = await run.c.get("/v1/agents", params={"session_id": run.sid, "domain": "ops"},
                            headers=bearer(run.coord_token))
        assert lbob.launcher_id not in {a["launcher_id"] for a in r.json()["agents"]}
        r = await run.c.post(f"/v1/sessions/{run.sid}/agents", headers=bearer(run.coord_token),
                             json={"task": "t", "launcher_key": run.lb.key,
                                   "profile_id": "obs2"})
        assert r.status_code == 202, r.text  # adding agents beyond the team is allowed


async def test_orders_to_member_and_team(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        obs_pid = await _member_pid(run)
        r = await run.c.post(f"/v1/sessions/{run.sid}/agents", headers=bearer(run.coord_token),
                             json={"task": "t", "launcher_key": run.lb.key, "profile_id": "obs2"})
        obs2 = await run.lb.join(run.c, await run.lb.expect("launch"))
        r = await _post(run, "/orders", run.coord_token,
                        {"kind": "redirect", "target": "team", "message": "focus on payments"})
        assert r.status_code == 200, r.text
        targets = {n["participant_id"] for n in r.json()["notes"]}
        assert targets == {obs_pid, obs2["participant_id"]} and run.coord_pid not in targets
        inbox = (await run.c.post(f"/v1/sessions/{run.sid}/participants/me/inbox/drain",
                                  headers=bearer(obs2["participant_token"]), json={})).json()
        notes = [m for m in inbox["messages"] if m["name"] == "supervisor.note"]
        assert notes[-1]["payload"]["kind"] == "redirect"
        r = await _post(run, "/orders", run.coord_token,
                        {"kind": "note", "target": run.team_lid, "message": "hi"})
        assert [n["participant_id"] for n in r.json()["notes"]] == [obs_pid]
        last = (await get_comp(run.c, run.cid, run.alice))["changes"][-1]
        assert last["data"] == {"order_kind": "note", "targets": [run.team_lid]}
        assert "hi" not in json.dumps(last)
        for bad in ({"kind": "undo", "target": "team", "message": "x"},
                    {"kind": "note", "target": "team"},
                    {"kind": "note", "target": "team", "message": "x", "y": 1}):
            r = await _post(run, "/orders", run.coord_token, bad)
            assert code(r) == (400, "invalid_request"), bad
        r = await _post(run, "/orders", run.coord_token,
                        {"kind": "note", "target": run.coord_pid, "message": "x"})
        assert code(r) == (404, "launch_not_found")
        for _ in range(28):  # 30 per minute in all
            r = await _post(run, "/orders", run.coord_token,
                            {"kind": "note", "target": "team", "message": "x"})
        assert r.status_code == 200
        r = await _post(run, "/orders", run.coord_token,
                        {"kind": "note", "target": "team", "message": "x"})
        assert code(r) == (429, "rate_limited")


async def test_operator_powers_end_and_moved_coordinator(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        obs_pid = await _member_pid(run)
        r = await _post(run, "/orders", run.creator, {"kind": "halt", "target": "team"})
        assert r.status_code == 200, r.text
        r = await _post(run, f"/members/{run.team_lid}/restart", run.alice)
        assert r.status_code == 200, r.text
        new = await run.lb.expect("launch")
        changes = (await get_comp(run.c, run.cid, run.alice))["changes"]
        assert [c["by"] for c in changes] == ["operator", "operator"]
        # the coordinator hears that the operator acted on its team
        evt = await run.wait_coord_event("composition.member_stopped")
        assert evt["payload"] == {"composition_id": run.cid, "launch_id": run.team_lid,
                                  "by": "operator"}
        # a moved coordinator loses its powers at once
        member = await run.lb.join(run.c, new)
        r = await run.c.put(f"/v1/sessions/{run.sid}/coordinator", headers=bearer(run.creator),
                            json={"participant_id": member["participant_id"]})
        assert r.status_code == 200, r.text
        r = await _post(run, "/orders", run.coord_token,
                        {"kind": "note", "target": "team", "message": "x"})
        assert code(r) == (403, "permission_denied")
        assert obs_pid
        # after the end: refused, and nothing is launched
        await run.close()
        r = await _post(run, f"/members/{new['launch_id']}/restart", run.creator)
        assert code(r) == (409, "composition_ended")
        assert await run.lb.no_frame("launch", wait=1.0)


async def test_restart_waits_for_the_machine_to_free_the_slot(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        run.lb.stop_ack_delay = 1.5  # the launcher frees the slot late
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        r = await _post(run, f"/members/{run.team_lid}/restart", run.coord_token)
        assert r.status_code == 200, r.text
        assert loop.time() - t0 >= 1.4
        stop_at = next(i for i, f in enumerate(run.lb.frames)
                       if f["type"] == "stop" and f["launch_id"] == run.team_lid)
        launch_at = next(i for i, f in enumerate(run.lb.frames)
                         if f["type"] == "launch" and f["launch_id"] == r.json()["launch"][
                             "launch_id"])
        assert stop_at < launch_at
        assert r.json()["launch"]["status"] == "started"
        last = (await get_comp(run.c, run.cid, run.alice))["changes"][-1]
        assert last["kind"] == "member_restart" and "error" not in last["data"]


async def test_restart_refused_when_the_member_never_stops(tmp_path: Path) -> None:
    async with running(tmp_path, env={"SW_COMPOSITION_RELAUNCH_WAIT_S": "2"}) as run:
        run.lb.stop_ack_delay = None  # never confirms
        r = await _post(run, f"/members/{run.team_lid}/restart", run.coord_token)
        assert code(r) == (409, "member_still_stopping")
        launches = [f for f in run.lb.frames if f["type"] == "launch"]
        assert len(launches) == 1  # only the original member's
        last = (await get_comp(run.c, run.cid, run.alice))["changes"][-1]
        assert last["kind"] == "member_stop" and last["data"] == {"launch_id": run.team_lid}


async def test_restart_refused_by_the_launcher_is_reported(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        run.lb.refuse = {"obs"}
        r = await _post(run, f"/members/{run.team_lid}/restart", run.creator)
        assert code(r) == (409, "no_free_slot")
        last = (await get_comp(run.c, run.cid, run.alice))["changes"][-1]
        assert last["kind"] == "member_restart"
        assert last["data"]["error"] == "no_free_slot" and last["data"]["new_launch_id"]


async def test_team_status_shows_the_launchers_stop_message(tmp_path: Path) -> None:
    async with running(tmp_path) as run:
        await run.lb.send({"type": "stopped", "launch_id": run.team_lid,
                           "reason": "runtime_failed", "message": "claude: not logged in"})

        async def stopped() -> dict[str, Any]:
            for _ in range(100):
                comp = await get_comp(run.c, run.cid, run.alice)
                if comp["team"][0]["status"] == "stopped":
                    return comp
                await asyncio.sleep(0.05)
            raise AssertionError("not stopped")

        comp = await stopped()
        assert comp["team"][0]["message"] == "claude: not logged in"
        changed = [e for e in await run.events() if e["kind"] == "agent.stopped"
                   and e["data"].get("launch_id") == run.team_lid]
        assert changed and changed[-1]["data"]["message"] == "claude: not logged in"
