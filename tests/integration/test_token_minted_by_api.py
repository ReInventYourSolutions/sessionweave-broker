"""``minted_by`` over REST and MCP: who a new token hangs under, and what a
revoke takes with it."""
from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import websockets

from sessionweave import accounts_cli
from tests.integration.accounts_fixtures import ADMIN, seeded_relay
from tests.integration.client import bearer
from tests.integration.inproc import InProc, inproc_relay, mcp_outcome

pytestmark = [pytest.mark.asyncio]


@pytest.fixture
async def relay(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[InProc]:
    env = {
        "SW_ADMIN_TOKEN": ADMIN,
        "SW_SESSION_CREATION": "account",
        "SW_PERSISTENCE_DB_PATH": str(tmp_path / "minted.db"),
    }
    async with inproc_relay(monkeypatch, env) as r:
        yield r


async def _account(r: InProc) -> str:
    a = await r.http.post(
        "/v1/accounts", json={"name": "alice", "status": "active"}, headers=bearer(ADMIN))
    assert a.status_code == 201, a.text
    return str(a.json()["account_id"])


async def _admin_mint(r: InProc, aid: str, **body: Any) -> dict[str, Any]:
    t = await r.http.post(f"/v1/accounts/{aid}/tokens", json=body, headers=bearer(ADMIN))
    assert t.status_code == 201, t.text
    return dict(t.json())


async def _mint(r: InProc, token: str, label: str, **body: Any) -> dict[str, Any]:
    t = await r.http.post("/v1/me/tokens", json={"label": label, **body}, headers=bearer(token))
    assert t.status_code == 201, t.text
    return dict(t.json())


async def _tokens(r: InProc, aid: str) -> dict[str, dict[str, Any]]:
    out = await r.http.get(f"/v1/accounts/{aid}", headers=bearer(ADMIN))
    return {t["label"]: t for t in out.json()["tokens"]}


async def _status(r: InProc, token: str) -> int:
    return int((await r.http.get("/v1/me", headers=bearer(token))).status_code)


@pytest.mark.parametrize("route", ["self_rest", "self_mcp", "admin_rest", "admin_mcp"])
async def test_every_revoke_takes_the_descendants(relay: InProc, route: str) -> None:
    r = relay
    aid = await _account(r)
    a = await _admin_mint(r, aid, label="a")
    b = await _mint(r, a["token"], "b")
    async with r.mcp() as c:
        status, out = await mcp_outcome(
            c, "account_token_create", {"account_token": b["token"], "label": "c"})
    assert status is None, out
    other = await _admin_mint(r, aid, label="other")

    listed = await _tokens(r, aid)
    assert [listed[x]["minted_by"] for x in ("a", "b", "c", "other")] == [
        None, a["token_id"], b["token_id"], None]

    url = f"/v1/me/tokens/{a['token_id']}"
    admin_url = f"/v1/accounts/{aid}/tokens/{a['token_id']}"
    if route == "self_rest":
        assert (await r.http.delete(url, headers=bearer(other["token"]))).status_code == 204
    elif route == "admin_rest":
        assert (await r.http.delete(admin_url, headers=bearer(ADMIN))).status_code == 204
    else:
        async with r.mcp() as c:
            name, args = (
                ("account_token_revoke", {"account_token": other["token"]})
                if route == "self_mcp" else
                ("admin_token_revoke", {"admin_token": ADMIN, "account_id": aid}))
            status, answer = await mcp_outcome(c, name, {**args, "token_id": a["token_id"]})
        assert status is None and answer == {"token_id": a["token_id"], "revoked": True}

    for token in (a["token"], b["token"], out["token"]):
        assert await _status(r, token) == 401
    assert await _status(r, other["token"]) == 200
    events = (await r.http.get("/v1/accounts/events", headers=bearer(ADMIN))).json()["events"]
    revoked = [e["data"]["token"]["label"] for e in events if e["kind"] == "token.revoked"]
    assert sorted(revoked) == ["a", "b", "c"]


async def test_a_remote_owner_token_and_the_admin_give_no_parent(relay: InProc) -> None:
    r = relay
    aid = await _account(r)
    cockpit = await _admin_mint(r, aid, label="cockpit", remote_owner=True)
    made = await _mint(r, cockpit["token"], "made")
    child = await _mint(r, made["token"], "child")
    listed = await _tokens(r, aid)
    assert listed["cockpit"]["minted_by"] is None and listed["made"]["minted_by"] is None
    assert listed["child"]["minted_by"] == made["token_id"]
    url = f"/v1/me/tokens/{cockpit['token_id']}"
    assert (await r.http.delete(url, headers=bearer(cockpit["token"]))).status_code == 204
    assert await _status(r, made["token"]) == 200 and await _status(r, child["token"]) == 200


async def test_replacing_your_own_token_keeps_the_new_one(relay: InProc) -> None:
    r = relay
    aid = await _account(r)
    old = await _admin_mint(r, aid, label="old")
    helper = await _mint(r, old["token"], "helper")
    new = await _mint(r, old["token"], "new", revoke_token_id=old["token_id"])
    assert new["revoked_token_id"] == old["token_id"]
    assert await _status(r, new["token"]) == 200
    assert await _status(r, old["token"]) == 401 and await _status(r, helper["token"]) == 401
    assert (await _tokens(r, aid))["new"]["minted_by"] == old["token_id"]
    # Revoking the replaced token again ends the replacement too.
    url = f"/v1/accounts/{aid}/tokens/{old['token_id']}"
    assert (await r.http.delete(url, headers=bearer(ADMIN))).status_code == 204
    assert await _status(r, new["token"]) == 401


@pytest.mark.integration
async def test_a_descendants_open_launcher_is_closed(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c:
        made = await c.post("/v1/me/tokens", json={"label": "child"}, headers=bearer(s.token))
        assert made.status_code == 201, made.text
        url = s.base.replace("http", "ws", 1) + "/v1/launchers/connect"
        ws = await websockets.connect(url, additional_headers=bearer(made.json()["token"]))
        await ws.send(json.dumps({"type": "hello", "machine": "box", "visibility": "personal",
                                  "allowed_accounts": [], "profiles": []}))
        assert json.loads(await ws.recv())["type"] == "welcome"
        other = await c.post(
            f"/v1/accounts/{s.acc.account_id}/tokens", json={"label": "x"},
            headers=bearer(ADMIN))
        parent = next(
            t for t in (await c.get("/v1/me", headers=bearer(other.json()["token"])))
            .json()["tokens"] if t["token_id"] == made.json()["token_id"])["minted_by"]
        r = await c.delete(f"/v1/me/tokens/{parent}", headers=bearer(other.json()["token"]))
        assert r.status_code == 204, r.text
        with contextlib.suppress(websockets.ConnectionClosed):
            async with asyncio.timeout(5):
                while True:
                    await ws.recv()
        assert ws.close_code == 4403


@pytest.mark.integration
async def test_the_cli_replaces_your_own_token_and_keeps_the_new_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c:
        mine = (await c.get("/v1/me", headers=bearer(s.token))).json()["current_token"]
        code = await asyncio.to_thread(accounts_cli.main, [
            "--url", s.base, f"--token={s.token}", "my-token-create", "--label", "next",
            "--revoke", mine["token_id"]])
        out = json.loads(capsys.readouterr().out)
        assert code == 0 and out["revoked_token_id"] == mine["token_id"]
        assert (await c.get("/v1/me", headers=bearer(out["token"]))).status_code == 200
        assert (await c.get("/v1/me", headers=bearer(s.token))).status_code == 401
