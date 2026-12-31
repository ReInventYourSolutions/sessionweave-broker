"""Starting, reading and listing compositions (composed sessions) over REST."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.accounts_fixtures import ADMIN, seeded_relay
from tests.integration.client import bearer
from tests.integration.composition_fixtures import (
    code,
    comp_def,
    comp_launcher,
    get_comp,
    key,
    wait_state,
)
from tests.integration.harness import relay_subprocess

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _start(c: httpx.AsyncClient, token: str | None, definition: dict[str, Any],
                 **body: Any) -> httpx.Response:
    return await c.post("/v1/compositions", json={"definition": definition, **body},
                        headers=bearer(token) if token else {})


async def _machines(c: httpx.AsyncClient, token: str) -> list[dict[str, Any]]:
    r = await c.get("/v1/me/launchers", headers=bearer(token))
    assert r.status_code == 200, r.text
    out: list[dict[str, Any]] = r.json()["launchers"]
    return out


async def test_start_launches_coordinator_only_and_tracks_the_team(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token, machine="node-a") as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb:
        alice = s.token
        r = await _start(c, alice, comp_def(("coord", la), [("obs", lb)]))
        assert r.status_code == 201, r.text
        out = r.json()
        assert set(out) == {"composition_id", "session_id", "state", "coordinator_launch_id",
                            "creator_token", "supervisor_token", "supervisor_token_id",
                            "owner_account_id", "expires_at"}
        assert out["state"] == "starting" and out["creator_token"]
        assert out["coordinator_launch_id"].startswith("lch_")
        assert out["owner_account_id"] == s.acc.account_id
        cid, sid = out["composition_id"], out["session_id"]
        order = await la.expect("launch")
        assert order["coordinator"] is True and order["profile_id"] == "coord"
        assert order["composition_id"] == cid and order["launch_id"] == out[
            "coordinator_launch_id"]
        assert "drive 50 orders" in order["task"] and lb.key in order["task"]
        assert "node-b" in order["task"] and cid in order["task"]
        assert await lb.no_frame("launch", wait=0.5)  # the team is NOT launched by the broker
        comp = await get_comp(c, cid, alice)
        assert comp["state"] == "starting" and comp["brief"] == order["task"]
        assert comp["coordinator"]["launch_id"] == out["coordinator_launch_id"]
        # the coordinator joins: running, and it is the session's coordinator
        joined = await la.join(c, order)
        assert joined["coordinator_id"] == joined["participant_id"]
        assert joined["composition_id"] == cid
        purpose = joined["purpose"]
        assert purpose["kind"] == "composition" and purpose["composition_id"] == cid
        assert "drive 50 orders" in purpose["instructions"]
        assert "a report per component" in purpose["instructions"]
        comp = await wait_state(c, cid, "running", alice)
        assert comp["coordinator"]["participant_id"] == joined["participant_id"]
        assert comp["coordinator"]["status"] == "joined"
        assert comp["team"] == [{"launcher_key": lb.key, "profile_id": "obs",
                                 "machine": "node-b", "launch_id": None,
                                 "participant_id": None, "status": "not_launched"}]
        assert comp["questions"] == [] and comp["alerts"] == [] and comp["changes"] == []
        assert "creator_token_hash" not in comp
        # the coordinator launches its team member by launcher key
        coord_token = joined["participant_token"]
        r = await c.post(f"/v1/sessions/{sid}/agents", headers=bearer(coord_token),
                         json={"task": "watch", "launcher_key": lb.key, "profile_id": "obs"})
        assert r.status_code == 202, r.text
        member = await lb.expect("launch")
        assert "coordinator" not in member and member["launch_id"] == r.json()["launch_id"]
        comp = await get_comp(c, cid, alice)
        assert comp["team"][0]["status"] == "pending"
        assert comp["team"][0]["launch_id"] == member["launch_id"]
        # the session says which composition it serves
        r = await c.get(f"/v1/sessions/{sid}", headers=bearer(out["creator_token"]))
        assert r.status_code == 200 and r.json()["composition_id"] == cid
        # the account's list and events
        r = await c.get("/v1/me/compositions", headers=bearer(alice))
        assert [x["composition_id"] for x in r.json()["compositions"]] == [cid]
        r = await c.get("/v1/me/compositions?state=ended", headers=bearer(alice))
        assert r.json()["compositions"] == []
        r = await c.get("/v1/me/compositions?state=bogus", headers=bearer(alice))
        assert code(r) == (400, "invalid_request")
        r = await c.get("/v1/me/compositions", headers=bearer(s.other_token))
        assert r.json()["compositions"] == []
        r = await c.get("/v1/me/events", headers=bearer(alice))
        started = [e for e in r.json()["events"] if e["kind"] == "composition.started"]
        assert len(started) == 1 and started[0]["data"] == {
            "composition_id": cid, "session_id": sid, "title": "checkout",
            "coordinator": {"machine": "node-a", "profile_id": "coord"},
            "team_size": 1, "end_mode": "ends_by_itself", "time_limit_s": None}


async def test_start_refusals_leave_nothing_behind(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token, machine="node-a") as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb, \
            comp_launcher(s.base, key(3), token=s.token, machine="old", features=[]) as lold, \
            comp_launcher(s.base, key(4), token=s.other_token, machine="bobs") as lbob:
        alice = s.token
        offline_key = key(9)
        cases = [
            (comp_def(("coord", la), [("obs", lb), ("obs", lb)]), 400, "invalid_request"),
            (comp_def(("obs", la)), 400, "invalid_request"),  # not coordinator-capable
            (comp_def(("coord", lold)), 409, "launcher_capability_missing"),
            (comp_def(("coord", la), [("obs", offline_key)]), 409, "launcher_offline"),
            (comp_def(("coord", la), [("nope", lb)]), 404, "profile_not_found"),
            # another account's machine is not visible
            (comp_def(("coord", la), [("obs", lbob)]), 409, "launcher_offline"),
            (comp_def(("coord", lbob)), 409, "launcher_offline"),
            (comp_def(("coord", la), session_config={"idle_ttl_seconds": 1}), 422,
             "invalid_config"),
            ({"title": "x"}, 400, "invalid_request"),
        ]
        for body, status, err in cases:
            r = await _start(c, alice, body)
            assert code(r) == (status, err), (body, r.text)
            assert offline_key not in r.text and lbob.key not in r.text
        # bad bodies and credentials
        r = await c.post("/v1/compositions", json={"definition": comp_def(("coord", la)),
                                                   "x": 1}, headers=bearer(alice))
        assert code(r) == (400, "invalid_request")
        r = await _start(c, None, comp_def(("coord", la)))
        assert code(r) == (401, "account_token_required")
        r = await _start(c, "swa_garbage", comp_def(("coord", la)))
        assert code(r) == (401, "invalid_account_token")
        r = await c.post("/v1/compositions", content=b"[1]", headers=bearer(alice))
        assert code(r) == (400, "invalid_request")
        assert (await c.get("/v1/me/sessions", headers=bearer(alice))).json()["sessions"] == []
        r = await c.get("/v1/me/compositions?state=all", headers=bearer(alice))
        assert r.json()["compositions"] == []
        assert all(a["running"] == 0 for m in await _machines(c, alice) for a in m["agents"])
        assert await la.no_frame("launch", wait=0.2)


async def test_busy_agents_and_live_cap(tmp_path: Path) -> None:
    env = {"SW_COMPOSITION_MAX_ACTIVE": "1"}
    async with seeded_relay(tmp_path, mode="account", env_extra=env) as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token, machine="node-a") as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb:
        alice = s.token
        # a plain session of alice takes the only slot of node-b/busy
        r = await c.post("/v1/sessions", json={}, headers=bearer(alice))
        made = r.json()
        r = await c.post(f"/v1/sessions/{made['session_id']}/agents",
                         headers=bearer(made["creator_token"]),
                         json={"task": "t", "launcher_key": lb.key, "profile_id": "busy"})
        assert r.status_code == 202, r.text
        r = await _start(c, alice, comp_def(("coord", la), [("busy", lb), ("obs", lb)]))
        assert code(r) == (409, "no_free_slot")
        assert "node-b/busy (1 of 1 running)" in r.json()["error"]["message"]
        r = await _start(c, alice, comp_def(("coord", la), [("obs", lb)]))
        assert r.status_code == 201, r.text
        r = await _start(c, alice, comp_def(("coord", la), [("obs", lb)]))
        assert code(r) == (409, "composition_limit")
        assert "at most 1 live" in r.json()["error"]["message"]


async def test_coordinator_launch_failure_ends_and_deletes_session(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token, machine="node-a") as la:
        la.close_on_launch = True
        r = await _start(c, s.token, comp_def(("coord", la)))
        assert r.status_code == 201, r.text
        out = r.json()
        comp = await wait_state(c, out["composition_id"], "ended", s.token)
        assert comp["ended_reason"] == "coordinator_failed"
        assert comp["coordinator"]["status"] == "failed"
        # `ended` shows before the session is deleted and the event recorded.
        async with asyncio.timeout(5):
            while True:
                r = await c.get(f"/v1/sessions/{out['session_id']}",
                                headers=bearer(out["creator_token"]))
                events = await c.get("/v1/me/events", headers=bearer(s.token))
                ended = [e for e in events.json()["events"] if e["kind"] == "composition.ended"]
                if r.status_code == 404 and ended:
                    break
                await asyncio.sleep(0.05)
        assert [e["data"]["reason"] for e in ended] == ["coordinator_failed"]


async def test_get_access_matrix_and_long_poll(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token, machine="node-a") as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb:
        out = (await _start(c, s.token, comp_def(("coord", la), [("obs", lb)]))).json()
        cid, sid, creator = out["composition_id"], out["session_id"], out["creator_token"]
        order = await la.expect("launch")
        # long poll: returns when the coordinator joins
        t = asyncio.create_task(c.get(f"/v1/compositions/{cid}?wait=10&since=1",
                                      headers=bearer(s.token)))
        await asyncio.sleep(0.3)
        assert not t.done()
        joined = await la.join(c, order)
        r = await asyncio.wait_for(t, 5)
        assert r.json()["state"] == "running" and r.json()["version"] > 1
        version = r.json()["version"]
        # no change: returns after the wait with the same version
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        r = await c.get(f"/v1/compositions/{cid}?wait=1&since={version}",
                        headers=bearer(s.token))
        assert r.json()["version"] == version and 0.8 < loop.time() - t0 < 3
        for q in ("wait=31", "wait=-1", "since=x", "wait=abc", "since=-2"):
            r = await c.get(f"/v1/compositions/{cid}?{q}", headers=bearer(s.token))
            assert code(r) == (400, "invalid_request"), q
        # who may read
        member = None
        r = await c.post(f"/v1/sessions/{sid}/agents", headers=bearer(joined[
            "participant_token"]), json={"task": "w", "launcher_key": lb.key,
                                         "profile_id": "obs"})
        member = await lb.join(c, await lb.expect("launch"))
        jt = (await c.post(f"/v1/sessions/{sid}/join-tokens", headers=bearer(creator))).json()
        for token in (creator, s.token, ADMIN, joined["participant_token"]):
            comp = await get_comp(c, cid, token)
            assert comp["composition_id"] == cid and "questions" in comp
        refused = {"bob": s.other_token, "join": jt["join_token"], "garbage": "garbage",
                   "member": member["participant_token"],
                   "supervisor": out["supervisor_token"], "none": None}
        for name, token in refused.items():
            r = await c.get(f"/v1/compositions/{cid}", headers=bearer(token) if token else {})
            assert code(r) == (404, "composition_not_found"), name
        r = await c.get(f"/v1/compositions/cmp_{'0' * 16}", headers=bearer(s.token))
        assert code(r) == (404, "composition_not_found")
        r = await c.get("/v1/compositions/whatever", headers=bearer(s.token))
        assert code(r) == (404, "composition_not_found") and "whatever" not in r.text
        # the open-mode list is refused in account mode
        r = await c.get("/v1/compositions")
        assert code(r) == (403, "permission_denied")


async def test_open_mode_list_and_get_without_credential(tmp_path: Path) -> None:
    db = str(tmp_path / "open.db")
    async with relay_subprocess(persistence_db_path=db) as base, \
            httpx.AsyncClient(base_url=base) as c, \
            comp_launcher(base, key(1), machine="node-a") as la:
        r = await _start(c, None, comp_def(("coord", la)))
        assert r.status_code == 201, r.text
        out = r.json()
        assert out["owner_account_id"] is None
        r = await c.get("/v1/compositions")
        assert [x["composition_id"] for x in r.json()["compositions"]] == [out["composition_id"]]
        assert "questions" not in r.json()["compositions"][0]
        comp = await get_comp(c, out["composition_id"], None)
        assert comp["owner_account_id"] is None and "questions" not in comp
        comp = await get_comp(c, out["composition_id"], out["creator_token"])
        assert comp["questions"] == []
        info = (await c.get("/v1/info")).json()
        assert info["capabilities"]["compositions"] is True


async def test_without_db_compositions_unavailable_and_info_false() -> None:
    async with relay_subprocess() as base, httpx.AsyncClient(base_url=base) as c:
        r = await c.post("/v1/compositions", json={"definition": {}})
        assert code(r) == (503, "compositions_unavailable")
        r = await c.get(f"/v1/compositions/cmp_{'0' * 16}")
        assert code(r) == (503, "compositions_unavailable")
        r = await c.get("/v1/compositions")
        assert code(r) == (503, "compositions_unavailable")
        info = (await c.get("/v1/info")).json()
        assert info["capabilities"]["compositions"] is False

