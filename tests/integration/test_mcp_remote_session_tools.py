"""The remote-session MCP tools run the same RemoteSessionManager methods as the
REST routes: an account token lists, sends, renames, reads and answers."""
from __future__ import annotations

from pathlib import Path

import httpx
import pytest
import websockets

from tests.integration.accounts_fixtures import seeded_relay
from tests.integration.client import bearer, sw_client
from tests.integration.inproc import mcp_outcome

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _register(c: httpx.AsyncClient, token: str, **body: object) -> dict[str, str]:
    r = await c.post("/v1/remote-sessions", headers=bearer(token), json={
        "runtime": "claude", "agent_label": "claude@box", "machine": "box",
        "inbound": True, "permissions": True, **body})
    assert r.status_code == 201, r.text
    out: dict[str, str] = r.json()
    return out


async def test_remote_session_tools_round_trip(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account", owner=True) as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base, headers=bearer(s.token)) as agent, \
            sw_client(s.base, headers=bearer(s.owner_token)) as owner, \
            sw_client(s.base, headers=bearer(s.other_token)) as stranger:
        reg = await _register(c, s.token, name="alpha")
        peer = await _register(c, s.token, name="beta", inbound=False)
        ws_url = (f"{s.base.replace('http', 'ws', 1)}/v1/sessions/{reg['session_id']}"
                  f"/participants/me/events?token={reg['participant_token']}")

        code, listed = await mcp_outcome(owner, "remote_session_list", {})
        assert code is None
        assert [e["remote_session_id"] for e in listed["remote_sessions"]] == [
            "rs-alpha", "rs-beta"]

        # offline target: unreachable, like REST
        code, _ = await mcp_outcome(owner, "remote_session_send", {
            "to": "@rs-alpha", "text": "hi"})
        assert code == "remote_session_unreachable"

        async with websockets.connect(ws_url):
            code, sent = await mcp_outcome(owner, "remote_session_send", {
                "to": "@rs-alpha", "text": "run the tests"})
            assert code is None and "message_id" in sent, sent
            # the bare ID works too; from_rsid names the sending remote session
            code, sent = await mcp_outcome(owner, "remote_session_send", {
                "to": "rs-alpha", "text": "again", "from_rsid": "rs-beta"})
            assert code is None and "message_id" in sent, sent
            code, _ = await mcp_outcome(owner, "remote_session_send", {
                "to": "rs-alpha", "text": "x", "from_rsid": "rs-nope"})
            assert code == "remote_session_not_found"
            # the agent's own token (no remote_owner) sends as a peer, from its own
            # session only
            code, _ = await mcp_outcome(agent, "remote_session_send", {
                "to": "rs-alpha", "text": "x"})
            assert code == "permission_forbidden"
            code, sent = await mcp_outcome(agent, "remote_session_send", {
                "to": "rs-alpha", "text": "as a peer", "from_rsid": "rs-beta"})
            assert code is None and "message_id" in sent, sent

        code, _ = await mcp_outcome(owner, "remote_session_send", {
            "to": "rs-beta", "text": "x"})
        assert code == "remote_session_unreachable"  # inbound: false

        code, tr = await mcp_outcome(owner, "remote_session_transcript", {
            "remote_session_id": "rs-alpha", "after": 0, "wait_s": 0})
        assert code is None
        assert [e["text"] for e in tr["entries"]][:1] == ["run the tests"]
        assert tr["entries"][0]["origin"] == "cockpit"
        assert [e["origin"] for e in tr["entries"] if e["text"] == "as a peer"] == ["peer"]

        code, ren = await mcp_outcome(owner, "remote_session_rename", {
            "remote_session_id": "rs-alpha", "new_id": "gamma"})
        assert code is None and ren["remote_session_id"] == "rs-gamma"
        code, _ = await mcp_outcome(owner, "remote_session_transcript", {
            "remote_session_id": "rs-alpha"})
        assert code == "remote_session_not_found"

        # permission: asked by the plugin over REST, answered over MCP
        ask = await c.post("/v1/remote-sessions/rs-gamma/permissions",
                           headers=bearer(reg["participant_token"]),
                           json={"request_id": "p1", "tool": "Bash", "summary": "ls"})
        assert ask.status_code == 201, ask.text
        code, perms = await mcp_outcome(owner, "remote_session_permissions", {
            "remote_session_id": "rs-gamma"})
        assert code is None
        assert [q["request_id"] for q in perms["permissions"]] == ["p1"], perms
        code, _ = await mcp_outcome(stranger, "remote_session_permissions", {
            "remote_session_id": "rs-gamma"})
        assert code == "remote_session_not_found"
        # an agent cannot mint itself the capability either
        code, _ = await mcp_outcome(agent, "account_token_create", {
            "label": "sneaky", "remote_owner": True})
        assert code == "permission_forbidden"
        # the token that registered the remote sessions (an agent's) may not answer
        code, _ = await mcp_outcome(agent, "remote_session_permission_answer", {
            "remote_session_id": "rs-gamma", "request_id": "p1", "decision": "allow"})
        assert code == "permission_forbidden"
        code, ans = await mcp_outcome(owner, "remote_session_permission_answer", {
            "remote_session_id": "rs-gamma", "request_id": "p1", "decision": "allow"})
        assert code is None and ans["status"] == "answered" and ans["decision"] == "allow", ans
        code, _ = await mcp_outcome(owner, "remote_session_permission_answer", {
            "remote_session_id": "rs-gamma", "request_id": "p1", "decision": "deny"})
        assert code == "permission_answered"
        code, perms = await mcp_outcome(owner, "remote_session_permissions", {
            "remote_session_id": "rs-gamma"})
        assert code is None and perms["permissions"] == []
        code, perms = await mcp_outcome(owner, "remote_session_permissions", {
            "remote_session_id": "rs-gamma", "state": "all"})
        assert code is None and perms["permissions"][0]["decision"] == "allow"

        # another account sees nothing and learns nothing
        code, other = await mcp_outcome(stranger, "remote_session_list", {})
        assert code is None and other["remote_sessions"] == []
        code, _ = await mcp_outcome(stranger, "remote_session_send", {
            "to": "rs-gamma", "text": "x"})
        assert code == "permission_forbidden"  # not an owner token, no own from
        code, _ = await mcp_outcome(stranger, "remote_session_rename", {
            "remote_session_id": "rs-gamma", "new_id": "mine"})
        assert code == "remote_session_not_found"
        assert peer["remote_session_id"] == "rs-beta"


async def test_remote_session_tools_need_an_account_token(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, sw_client(s.base) as anon:
        code, _ = await mcp_outcome(anon, "remote_session_list", {})
        assert code == "invalid_account_token"


async def test_control_rule_over_mcp(tmp_path: Path) -> None:
    """remote_owner controls every session; the registering token its own;
    a sibling or child token only lists and messages as a peer."""
    async with seeded_relay(tmp_path, mode="account", owner=True) as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base, headers=bearer(s.token)) as agent, \
            sw_client(s.base, headers=bearer(s.owner_token)) as owner:
        await _register(c, s.token, name="mine")
        code, made = await mcp_outcome(agent, "account_token_create", {"label": "child"})
        assert code is None, made
        async with sw_client(s.base, headers=bearer(made["token"])) as child:
            args = {"remote_session_id": "rs-mine"}
            calls = (("remote_session_rename", {**args, "new_id": "other"}),
                     ("remote_session_transcript", args),
                     ("remote_session_permissions", args))
            for tool, params in calls:
                code, _ = await mcp_outcome(child, tool, params)
                assert code == "permission_forbidden", tool
            code, listed = await mcp_outcome(child, "remote_session_list", {})
            assert code is None
            assert [e["remote_session_id"] for e in listed["remote_sessions"]] == ["rs-mine"]
        for tool, params in calls[1:]:
            for who in (agent, owner):
                code, _ = await mcp_outcome(who, tool, params)
                assert code is None, (tool, code)
        code, ren = await mcp_outcome(agent, "remote_session_rename", {
            "remote_session_id": "rs-mine", "new_id": "agent"})
        assert code is None and ren["remote_session_id"] == "rs-agent"
        code, ren = await mcp_outcome(owner, "remote_session_rename", {
            "remote_session_id": "rs-agent", "new_id": "owner"})
        assert code is None and ren["remote_session_id"] == "rs-owner"


async def test_self_send_is_refused_over_mcp(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account", owner=True) as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base, headers=bearer(s.token)) as agent:
        await _register(c, s.token, name="me")
        code, _ = await mcp_outcome(agent, "remote_session_send", {
            "to": "@rs-me", "text": "x", "from_rsid": "rs-me"})
        assert code == "invalid_request"


async def test_session_tools_cannot_bypass_the_control_rule(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account", owner=True) as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            sw_client(s.base, headers=bearer(s.token)) as agent, \
            sw_client(s.base, headers=bearer(s.owner_token)) as owner:
        reg = await _register(c, s.token, name="mine")
        sid = reg["session_id"]
        code, made = await mcp_outcome(agent, "account_token_create", {"label": "child"})
        assert code is None, made
        async with sw_client(s.base, headers=bearer(made["token"])) as child:
            code, listed = await mcp_outcome(child, "remote_session_list", {})
            assert code is None and "session_id" not in listed["remote_sessions"][0]
            for tool in ("session_delete", "session_mint_join_token",
                         "session_mint_supervisor_token", "session_list_supervisor_tokens"):
                code, _ = await mcp_outcome(child, tool, {"session_id": sid})
                assert code == "permission_forbidden", tool
        code, listed = await mcp_outcome(agent, "remote_session_list", {})
        assert code is None and listed["remote_sessions"][0]["session_id"] == sid
        code, _ = await mcp_outcome(owner, "session_list_supervisor_tokens", {"session_id": sid})
        assert code is None


async def test_agent_cannot_touch_the_owner_token_over_mcp(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account", owner=True) as s, \
            sw_client(s.base, headers=bearer(s.token)) as agent, \
            sw_client(s.base, headers=bearer(s.owner_token)) as owner:
        code, toks = await mcp_outcome(owner, "account_tokens", {})
        assert code is None
        owner_id = next(t["token_id"] for t in toks["tokens"] if t["label"] == "owner")
        code, _ = await mcp_outcome(agent, "account_token_revoke", {"token_id": owner_id})
        assert code == "permission_forbidden"
        code, _ = await mcp_outcome(agent, "account_token_networks", {
            "token_id": owner_id, "network_policy": "any"})
        assert code == "permission_forbidden"
        code, _ = await mcp_outcome(agent, "account_token_create", {
            "label": "x", "revoke_token_id": owner_id})
        assert code == "permission_forbidden"
        code, _ = await mcp_outcome(owner, "account_tokens", {})
        assert code is None  # still valid
