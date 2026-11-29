"""The composition MCP tools run the same CompositionManager methods as the
REST routes: same answers, same error codes."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.accounts_fixtures import seeded_relay
from tests.integration.client import bearer, sw_client
from tests.integration.composition_fixtures import (
    CompLauncher,
    comp_def,
    comp_launcher,
    key,
    wait_state,
)
from tests.integration.inproc import mcp_outcome, rest_outcome

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_VOLATILE = ("composition_id", "session_id", "coordinator_launch_id", "creator_token",
             "supervisor_token", "supervisor_token_id", "expires_at")


def _shape(out: dict[str, Any]) -> dict[str, Any]:
    return {k: (type(v).__name__ if k in _VOLATILE else v) for k, v in out.items()}


def _stable(comp: dict[str, Any]) -> dict[str, Any]:
    """A composition without the fields that differ between two reads."""
    return {k: v for k, v in comp.items() if k not in ("version",)}


async def _coordinator(c: httpx.AsyncClient, la: CompLauncher, cid: str,
                       creator: str) -> dict[str, Any]:
    order = await la.expect("launch")
    joined = await la.join(c, order)
    await wait_state(c, cid, "running", creator)
    return {**joined, "launch_id": order["launch_id"]}


async def test_composition_tools_match_rest(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base, headers=bearer(s.token)) as m, \
            comp_launcher(s.base, key(1), token=s.token) as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb:
        d = comp_def(("coord", la), [("obs", lb)],
                     end={"mode": "stays_active", "time_limit_s": None})
        # start through both surfaces
        code, rest = rest_outcome(await c.post("/v1/compositions", json={"definition": d},
                                               headers=bearer(s.token)))
        assert code is None
        rest_coord = await _coordinator(c, la, rest["composition_id"], s.token)
        mcp_code, made = await mcp_outcome(m, "composition_start", {"definition": d})
        assert mcp_code is None, made
        assert _shape(made) == _shape(rest)
        mcp_coord = await _coordinator(c, la, made["composition_id"], s.token)
        cid = made["composition_id"]
        # get and list
        rest_get = rest_outcome(await c.get(f"/v1/compositions/{cid}",
                                            headers=bearer(s.token)))
        mcp_get = await mcp_outcome(m, "composition_get", {"composition_id": cid})
        assert rest_get[0] is None and mcp_get[0] is None
        assert _stable(rest_get[1]) == _stable(mcp_get[1])
        rest_list = rest_outcome(await c.get("/v1/me/compositions?state=all",
                                             headers=bearer(s.token)))
        mcp_list = await mcp_outcome(m, "composition_list", {"state": "all"})
        assert [_stable(x) for x in rest_list[1]["compositions"]] == [
            _stable(x) for x in mcp_list[1]["compositions"]]
        # the coordinator delivers through each surface (Bearer participant token)
        la.reports[rest_coord["launch_id"]] = b"# rest"
        la.reports[mcp_coord["launch_id"]] = b"# rest"
        rest_del = rest_outcome(await c.post(
            f"/v1/compositions/{rest['composition_id']}/report",
            headers=bearer(rest_coord["participant_token"]),
            json={"session_id": rest["session_id"]}))
        async with sw_client(s.base, headers=bearer(mcp_coord["participant_token"])) as mc:
            mcp_del = await mcp_outcome(mc, "composition_report_deliver", {
                "composition_id": cid, "session_id": made["session_id"]})
            # the coordinator reads its composition and launches with launcher_key
            got = await mcp_outcome(mc, "composition_get", {"composition_id": cid})
            assert got[0] is None and got[1]["questions"] == []
            launched = await mcp_outcome(mc, "agents_launch", {
                "session_id": made["session_id"], "task": "watch",
                "launcher_key": lb.key, "profile_id": "obs"})
            assert launched[0] is None, launched
        assert rest_del[0] is None and mcp_del[0] is None
        strip = ("delivered_at", "launch_id")
        assert {k: v for k, v in rest_del[1]["report"].items() if k not in strip} == {
            k: v for k, v in mcp_del[1]["report"].items() if k not in strip}
        # report text
        r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(s.token))
        mcp_rep = await mcp_outcome(m, "composition_report_get", {"composition_id": cid})
        assert mcp_rep[0] is None and mcp_rep[1]["text"] == r.text == "# rest"
        assert mcp_rep[1]["seq"] == int(r.headers["x-report-seq"])
        # close
        rest_close = rest_outcome(await c.post(
            f"/v1/compositions/{rest['composition_id']}/close", headers=bearer(s.token)))
        mcp_close = await mcp_outcome(m, "composition_close", {"composition_id": cid})
        assert rest_close[1]["ended_reason"] == mcp_close[1]["ended_reason"] == "closed"
        # template
        tpl = rest_outcome(await c.get("/v1/definition-templates/coordinator",
                                       params={"workdir": "/srv/app"}))
        mcp_tpl = await mcp_outcome(m, "definition_template",
                                    {"name": "coordinator", "workdir": "/srv/app"})
        assert tpl == mcp_tpl


async def test_composition_tool_errors_match_rest(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base) as m, \
            comp_launcher(s.base, key(1), token=s.token) as la, \
            comp_launcher(s.base, key(2), token=s.token, machine="node-b") as lb:
        r = await c.post("/v1/compositions", json={"definition": comp_def(("coord", la))},
                         headers=bearer(s.token))
        out = r.json()
        cid, sid = out["composition_id"], out["session_id"]
        coord = await _coordinator(c, la, cid, s.token)
        unknown = "cmp_" + "0" * 16
        busy = comp_def(("coord", la), [("busy", lb)])
        lb_session = (await c.post("/v1/sessions", json={}, headers=bearer(s.token))).json()
        await c.post(f"/v1/sessions/{lb_session['session_id']}/agents",
                     headers=bearer(lb_session["creator_token"]),
                     json={"task": "t", "launcher_key": lb.key, "profile_id": "busy"})
        rows: list[tuple[str, Any, str, dict[str, Any]]] = [
            ("unknown id", c.get(f"/v1/compositions/{unknown}", headers=bearer(s.token)),
             "composition_get", {"composition_id": unknown, "token": s.token}),
            ("wrong token", c.get(f"/v1/compositions/{cid}", headers=bearer(s.other_token)),
             "composition_get", {"composition_id": cid, "token": s.other_token}),
            ("not delivered", c.get(f"/v1/compositions/{cid}/report", headers=bearer(s.token)),
             "composition_report_get", {"composition_id": cid, "token": s.token}),
            ("report missing", c.post(f"/v1/compositions/{cid}/report",
                                      headers=bearer(coord["participant_token"]),
                                      json={"session_id": sid}),
             "composition_report_deliver", {"composition_id": cid, "session_id": sid,
                                            "participant_token": coord["participant_token"]}),
            ("operator delivers", c.post(f"/v1/compositions/{cid}/report",
                                         headers=bearer(s.token), json={"session_id": sid}),
             "composition_report_deliver", {"composition_id": cid, "session_id": sid,
                                            "participant_token": s.token}),
            ("busy", c.post("/v1/compositions", json={"definition": busy},
                            headers=bearer(s.token)),
             "composition_start", {"definition": busy, "account_token": s.token}),
            ("offline", c.post("/v1/compositions",
                               json={"definition": comp_def(("coord", key(9)))},
                               headers=bearer(s.token)),
             "composition_start", {"definition": comp_def(("coord", key(9))),
                                   "account_token": s.token}),
            ("list without token", c.get("/v1/compositions"), "composition_list", {}),
        ]
        expected = ["composition_not_found", "composition_not_found", "report_not_delivered",
                    "report_missing", "permission_denied", "no_free_slot",
                    "launcher_offline", "permission_denied"]
        for (name, rest_call, tool, args), want in zip(rows, expected, strict=True):
            rest_code, _ = rest_outcome(await rest_call)
            mcp_code, body = await mcp_outcome(m, tool, args)
            assert rest_code == mcp_code == want, (name, rest_code, mcp_code, body)
        # ended: closing twice answers the same; delivering after the end reaches nothing
        await c.post(f"/v1/compositions/{cid}/close", headers=bearer(s.token))
        mcp_code, _ = await mcp_outcome(m, "composition_report_deliver", {
            "composition_id": cid, "session_id": sid,
            "participant_token": coord["participant_token"]})
        rest_code, _ = rest_outcome(await c.post(
            f"/v1/compositions/{cid}/report", headers=bearer(coord["participant_token"]),
            json={"session_id": sid}))
        assert rest_code == mcp_code == "composition_not_found"


async def test_member_tools_match_rest(tmp_path: Path) -> None:
    from tests.integration.test_composition_end import running

    async with running(tmp_path) as run, \
            sw_client(run.s.base, headers=bearer(run.coord_token)) as mc:
        assert run.team_lid is not None and run.team_token is not None
        base = f"/v1/compositions/{run.cid}"
        rows: list[tuple[str, str, dict[str, Any], str, dict[str, Any], str | None]] = [
            ("order", f"{base}/orders", {"kind": "note", "target": "team", "message": "m"},
             "composition_order", {"kind": "note", "target": "team", "message": "m"}, None),
            ("stop self", f"{base}/members/{run.coord_lid}/stop", {},
             "composition_member_stop", {"launch_id": run.coord_lid}, "launch_not_found"),
            ("restart unknown", f"{base}/members/lch_0000000000000000/restart", {},
             "composition_member_restart", {"launch_id": "lch_0000000000000000"},
             "launch_not_found"),
            ("replace unknown", f"{base}/members/lch_0000000000000000/replace",
             {"launcher_key": run.lb.key, "profile_id": "obs2"},
             "composition_member_replace", {"launch_id": "lch_0000000000000000",
                                            "launcher_key": run.lb.key, "profile_id": "obs2"},
             "launch_not_found"),
        ]
        for name, path, body, tool, args, want in rows:
            rest_code, rest_out = rest_outcome(await run.c.post(
                path, json=body, headers=bearer(run.coord_token)))
            mcp_code, mcp_out = await mcp_outcome(mc, tool, {"composition_id": run.cid, **args})
            assert rest_code == mcp_code == want, (name, rest_out, mcp_out)
            if want is None:
                assert len(rest_out["notes"]) == len(mcp_out["notes"]) == 1
        # a team member's token: permission_denied through both
        rest_code, _ = rest_outcome(await run.c.post(
            f"{base}/members/{run.team_lid}/stop", json={}, headers=bearer(run.team_token)))
        mcp_code, _ = await mcp_outcome(mc, "composition_member_stop", {
            "composition_id": run.cid, "launch_id": run.team_lid,
            "participant_token": run.team_token})
        assert rest_code == mcp_code == "permission_denied"
        # success: stop through MCP, restart through REST
        mcp_code, out = await mcp_outcome(mc, "composition_member_stop", {
            "composition_id": run.cid, "launch_id": run.team_lid})
        assert mcp_code is None and out == {"launch_id": run.team_lid, "status": "stopped"}
        rest_code, rest_out = rest_outcome(await run.c.post(
            f"{base}/members/{run.team_lid}/restart", json={},
            headers=bearer(run.coord_token)))
        assert rest_code is None and rest_out["stopped"] == run.team_lid


async def test_dialogue_tools_match_rest(tmp_path: Path) -> None:
    from tests.integration.test_composition_end import running

    async with running(tmp_path, team=False) as run, \
            sw_client(run.s.base, headers=bearer(run.coord_token)) as mc, \
            sw_client(run.s.base, headers=bearer(run.creator)) as mo:
        base = f"/v1/compositions/{run.cid}"
        rq = rest_outcome(await run.c.post(f"{base}/questions", headers=bearer(run.coord_token),
                                           json={"text": "a?", "options": ["y", "n"]}))
        mq = await mcp_outcome(mc, "composition_ask", {"composition_id": run.cid, "text": "b?",
                                                       "options": ["y", "n"]})
        assert rq[0] is None and mq[0] is None and set(rq[1]) == set(mq[1])
        ra = rest_outcome(await run.c.post(f"{base}/questions/{rq[1]['question_id']}/answer",
                                           headers=bearer(run.creator), json={"option": 1}))
        ma = await mcp_outcome(mo, "composition_answer", {
            "composition_id": run.cid, "question_id": mq[1]["question_id"], "option": 1})
        assert ra[1]["status"] == ma[1]["status"] == "answered"
        for surface in ("rest", "mcp"):  # an answered question is gone
            if surface == "rest":
                got = rest_outcome(await run.c.post(
                    f"{base}/questions/{rq[1]['question_id']}/answer",
                    headers=bearer(run.creator), json={"option": 0}))[0]
            else:
                got = (await mcp_outcome(mo, "composition_answer", {
                    "composition_id": run.cid, "question_id": mq[1]["question_id"],
                    "option": 0}))[0]
            assert got == "question_not_found", surface
        ral = rest_outcome(await run.c.post(f"{base}/alerts", headers=bearer(run.coord_token),
                                            json={"level": "warning", "text": "x"}))
        mal = await mcp_outcome(mc, "composition_alert", {"composition_id": run.cid,
                                                          "level": "warning", "text": "y"})
        assert set(ral[1]) == set(mal[1]) == {"alert_id"}
        # the operator cannot alert; the coordinator cannot answer
        assert (await mcp_outcome(mo, "composition_alert", {
            "composition_id": run.cid, "level": "info", "text": "z"}))[0] == "permission_denied"
        assert rest_outcome(await run.c.post(f"{base}/alerts", headers=bearer(run.creator),
                                             json={"level": "info", "text": "z"}))[0] == (
            "permission_denied")


async def test_course_tools_match_rest(tmp_path: Path) -> None:
    from tests.integration.test_composition_end import running

    end = {"mode": "ends_by_itself", "time_limit_s": 600, "grace_s": 30}
    async with running(tmp_path, team=False, end=end) as run, \
            sw_client(run.s.base, headers=bearer(run.coord_token)) as mc:
        base = f"/v1/compositions/{run.cid}"
        h = bearer(run.coord_token)
        r = rest_outcome(await run.c.post(f"{base}/extend", headers=h, json={"add_s": 60}))
        m = await mcp_outcome(mc, "composition_extend", {"composition_id": run.cid,
                                                         "add_s": 60})
        assert r[0] is None and m[0] is None
        assert m[1]["extensions_used"] == r[1]["extensions_used"] + 1 == 2
        r = rest_outcome(await run.c.patch(base, headers=h, json={"goal": "g2"}))
        m = await mcp_outcome(mc, "composition_update", {"composition_id": run.cid,
                                                         "expected": "e2"})
        assert m[1]["definition_revision"] == r[1]["definition_revision"] + 1 == 3
        bad_end = {"mode": "stays_active", "time_limit_s": None}
        r = rest_outcome(await run.c.patch(base, headers=h, json={"end": bad_end}))
        m = await mcp_outcome(mc, "composition_update", {"composition_id": run.cid,
                                                         "end": bad_end})
        assert r[0] == m[0] == "permission_denied"
        m = await mcp_outcome(mc, "composition_pause", {"composition_id": run.cid})
        assert m[1]["paused_by"] == "coordinator"
        r = rest_outcome(await run.c.post(f"{base}/resume", headers=h, json={}))
        assert r[1]["paused"] is False
        r = rest_outcome(await run.c.post(f"{base}/extend", headers=h, json={"add_s": 1}))
        m = await mcp_outcome(mc, "composition_extend", {"composition_id": run.cid,
                                                         "add_s": 1})
        assert r[0] == m[0] == "invalid_request"
        m = await mcp_outcome(mc, "composition_close", {"composition_id": run.cid})
        assert m[0] == "permission_denied"
        m = await mcp_outcome(mc, "composition_close", {"composition_id": run.cid,
                                                        "token": run.creator, "grace_s": 30})
        assert m[0] is None and m[1]["closing_at"] is not None
