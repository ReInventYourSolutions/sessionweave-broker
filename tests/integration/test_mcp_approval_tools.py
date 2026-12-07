"""The approval MCP tools run the same ApprovalManager methods as the REST
routes: an agent asks and waits, deciders list, decide and switch the mode."""
from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest

from tests.integration.accounts_fixtures import seeded_relay
from tests.integration.client import bearer, sw_client
from tests.integration.composition_fixtures import comp_launcher, key, prof
from tests.integration.inproc import mcp_outcome

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_approval_tools_round_trip(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base, headers=bearer(s.token)) as owner, \
            comp_launcher(s.base, key(7), token=s.token, profiles=[prof("obs")]) as la:
        made = (await c.post("/v1/sessions", headers=bearer(s.token), json={})).json()
        sid, creator = made["session_id"], made["creator_token"]
        r = await c.post(f"/v1/sessions/{sid}/agents", headers=bearer(creator),
                         json={"task": "w", "launcher_key": key(7), "profile_id": "obs"})
        assert r.status_code == 202, r.text
        launch_id = r.json()["launch_id"]
        joined = await la.join(c, await la.expect("launch"))
        agent = {"session_id": sid, "participant_token": joined["participant_token"]}

        async with sw_client(s.base) as ag:
            # a TOML profile is auto: approved at once
            code, req = await mcp_outcome(ag, "approval_request", {
                **agent, "type": "network", "description": "fetch example.org"})
            assert code is None and req["status"] == "approved", req
            # the agent is not a decider
            code, _ = await mcp_outcome(ag, "approval_list", {
                "session_id": sid, "token": joined["participant_token"]})
            assert code == "approval_forbidden"

            code, entry = await mcp_outcome(owner, "approval_mode", {
                "session_id": sid, "launch_id": launch_id, "mode": "always"})
            assert code is None and entry["mode"] == "always", entry
            code, req = await mcp_outcome(ag, "approval_request", {
                **agent, "type": "shell", "description": "run the tests"})
            assert code is None and req["status"] == "pending", req
            rid = req["request_id"]
            code, waited = await mcp_outcome(ag, "approval_wait", {
                **agent, "request_id": rid, "wait_s": 0})
            assert code is None and waited["status"] == "pending"

            code, listed = await mcp_outcome(owner, "approval_list", {"session_id": sid})
            assert code is None
            assert [x["request_id"] for x in listed["requests"]] == [rid]
            assert listed["agents"][0]["launch_id"] == launch_id

            wait = asyncio.create_task(mcp_outcome(ag, "approval_wait", {
                **agent, "request_id": rid, "wait_s": 10}))
            await asyncio.sleep(0.3)
            code, done = await mcp_outcome(owner, "approval_decide", {
                "session_id": sid, "request_id": rid, "decision": "approve",
                "reason": "ok"})
            assert code is None and done["status"] == "approved", done
            assert done["decided_by"]["role"] == "operator"
            wcode, w = await wait
            assert wcode is None and w["status"] == "approved"
            code, _ = await mcp_outcome(owner, "approval_decide", {
                "session_id": sid, "request_id": rid, "decision": "deny"})
            assert code == "approval_decided"
            code, _ = await mcp_outcome(owner, "approval_decide", {
                "session_id": sid, "request_id": "agr_" + "0" * 16, "decision": "deny"})
            assert code == "approval_not_found"
            code, _ = await mcp_outcome(owner, "approval_mode", {
                "session_id": sid, "launch_id": "nope", "mode": "auto"})
            assert code == "launch_not_found"
