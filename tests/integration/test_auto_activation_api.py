"""Automatic activation over REST, behind the middlewares ``main`` installs."""
from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx2
import pytest
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from sessionweave.proxy_trust import PeerTrustMiddleware
from tests.integration.client import bearer
from tests.integration.inproc import BASE, InProc, inproc_relay

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ADMIN = "adm-token-xyz"
ROOT = "/v1/device-logins"
LISTED, OUTSIDE, PROXY = "10.1.2.3", "203.0.113.7", "172.28.0.10"
LEVELS = ["new-names", "any-name"]


class Relay:
    def __init__(self, inproc: InProc) -> None:
        self.inproc = inproc
        self.app = PeerTrustMiddleware(
            ProxyHeadersMiddleware(inproc.app, trusted_hosts=PROXY), PROXY)

    async def call(
        self, method: str, path: str, *, ip: str = LISTED, token: str | None = None,
        headers: dict[str, str] | None = None, **kw: Any,
    ) -> Any:
        transport = httpx2.ASGITransport(app=self.app, client=(ip, 5555))
        async with httpx2.AsyncClient(transport=transport, base_url=BASE) as http:
            return await http.request(
                method, path, headers={**(bearer(token) if token else {}), **(headers or {})},
                **kw)

    async def post(self, path: str, body: Any, **kw: Any) -> Any:
        return await self.call("POST", path, json=body, **kw)

    async def account(self, name: str, status: str = "active") -> str:
        account = await self.inproc.deps.accounts.create(name, status=status)
        return str(account.account_id)

    async def names(self) -> list[tuple[str, str, str]]:
        accounts = await self.inproc.deps.accounts.list_accounts()
        return [(a.name, a.status, a.created_by) for a in accounts]

    async def events(self, account_id: str) -> list[dict[str, Any]]:
        r = await self.call("GET", f"/v1/accounts/events?account_id={account_id}", token=ADMIN)
        assert r.status_code == 200, r.text
        out: list[dict[str, Any]] = r.json()["events"]
        return out


@contextlib.asynccontextmanager
async def relay_at(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, **env: str
) -> AsyncIterator[Relay]:
    for name in ("SW_LOGIN_URL", "SW_AUTO_ACTIVATE_NETWORKS", "SW_AUTO_ACTIVATE_NAMES",
                 "SW_FORWARDED_ALLOW_IPS"):
        monkeypatch.delenv(name, raising=False)
    full = {
        "SW_ADMIN_TOKEN": ADMIN, "SW_SESSION_CREATION": "account",
        "SW_PERSISTENCE_DB_PATH": str(tmp_path / "auto.db"),
        "SW_AUTO_ACTIVATE_NETWORKS": "10.0.0.0/8", **env,
    }
    async with inproc_relay(monkeypatch, full) as inproc:
        yield Relay(inproc)


def ask(name: str) -> dict[str, str]:
    return {"account_name": name, "hostname": "box"}


@pytest.mark.parametrize(
    "level,status,expected",
    [
        ("new-names", None, "approved"), ("new-names", "active", "pending"),
        ("new-names", "pending", "pending"), ("new-names", "disabled", "pending"),
        ("any-name", None, "approved"), ("any-name", "active", "approved"),
        ("any-name", "pending", "pending"), ("any-name", "disabled", "pending"),
    ],
)
async def test_name_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, level: str, status: str | None,
    expected: str,
) -> None:
    async with relay_at(monkeypatch, tmp_path, SW_AUTO_ACTIVATE_NAMES=level) as relay:
        if status:
            await relay.account("alice", status)
        before = await relay.names()
        # From elsewhere first: nothing is approved and no account is made.
        r = await relay.post(ROOT, ask("Alice"), ip=OUTSIDE)
        assert (r.status_code, r.json()["status"]) == (201, "pending"), r.text
        assert await relay.names() == before
        r = await relay.post(ROOT, ask("Alice"))
        assert (r.status_code, r.json()["status"]) == (201, expected), r.text
        assert await relay.names() == (before if status else [("Alice", "active", "auto")])
        made = r.json()
        r = await relay.post(f"{ROOT}/token", {"device_code": made["device_code"]})
        assert r.json()["status"] == expected, r.text


async def test_new_and_existing_names_answer_alike_at_any_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    async with relay_at(monkeypatch, tmp_path, SW_AUTO_ACTIVATE_NAMES="any-name") as relay:
        await relay.account("alice")
        old = (await relay.post(ROOT, ask("alice"))).json()
        new = (await relay.post(ROOT, ask("carol"))).json()
        assert set(old) == set(new) == {
            "device_code", "user_code", "verification_url", "expires_in", "interval", "status"}
        assert old["status"] == new["status"] == "approved"
        assert (old["user_code"], old["verification_url"]) == (None, None)


async def test_events_of_an_automatic_approval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    async with relay_at(monkeypatch, tmp_path) as relay:
        made = (await relay.post(ROOT, ask("alice"))).json()
        got = (await relay.post(f"{ROOT}/token", {"device_code": made["device_code"]})).json()
        events = await relay.events(got["account_id"])
        assert [e["kind"] for e in events] == ["device_login.approved", "token.created"]
        assert events[0]["data"]["by"] == "auto:new-names"


@pytest.mark.parametrize("level", LEVELS)
async def test_web_pages_and_untrusted_proxies_are_not_approved(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, level: str
) -> None:
    async with relay_at(monkeypatch, tmp_path, SW_AUTO_ACTIVATE_NAMES=level) as relay:
        # A web page may not even ask (contract amendment).
        r = await relay.post(ROOT, ask("alice"), headers={"Origin": "http://intranet.example"})
        assert (r.status_code, r.json()["error"]["code"]) == (403, "permission_forbidden")
        forged = {"X-Forwarded-For": "10.9.9.9"}
        for ip in (LISTED, OUTSIDE):
            r = await relay.post(ROOT, ask("alice"), ip=ip, headers=forged)
            assert r.json()["status"] == "pending", r.text
        assert await relay.names() == []
        # The listed proxy naming a listed client is believed.
        r = await relay.post(ROOT, ask("alice"), ip=PROXY, headers=forged)
        assert r.json()["status"] == "approved", r.text


@pytest.mark.parametrize("level", LEVELS)
async def test_with_a_login_url_there_is_a_link_instead(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, level: str
) -> None:
    url = "https://cockpit.example.com/connect"
    async with relay_at(
        monkeypatch, tmp_path, SW_AUTO_ACTIVATE_NAMES=level, SW_LOGIN_URL=url
    ) as relay:
        out = (await relay.post(ROOT, ask("alice"))).json()
        assert out["status"] == "pending" and out["verification_url"].startswith(url + "#code=")
        assert await relay.names() == []


async def test_eleventh_attempt_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    async with relay_at(monkeypatch, tmp_path) as relay:
        now = [1_000_000_000]
        relay.inproc.deps.device_logins.clock_ms = lambda: now[0]
        for i in range(10):
            made = (await relay.post(ROOT, ask(f"user{i}"))).json()
            await relay.post(f"{ROOT}/token", {"device_code": made["device_code"]})
            now[0] += 30_000
        r = await relay.post(ROOT, ask("user10"))
        assert (r.status_code, r.json()["error"]["code"]) == (429, "rate_limited"), r.text


async def test_an_automatic_token_has_no_owner_powers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    async with relay_at(monkeypatch, tmp_path, SW_AUTO_ACTIVATE_NAMES="any-name") as relay:
        store = relay.inproc.deps.accounts
        aid = await relay.account("alice")
        owner, _ = await store.create_token(aid, "cockpit", remote_owner=True)
        agent, _ = await store.create_token(aid, "agent")
        base = "/v1/remote-sessions"
        r = await relay.post(base, {
            "name": "mine", "runtime": "claude", "agent_label": "claude@box", "machine": "box",
            "inbound": True, "permissions": True}, token=agent)
        assert r.status_code == 201, r.text
        plugin = r.json()["participant_token"]
        r = await relay.post(f"{base}/rs-mine/permissions",
                             {"request_id": "q", "tool": "Bash", "summary": "ls"}, token=plugin)
        assert r.status_code == 201, r.text

        made = (await relay.post(ROOT, ask("alice"))).json()
        got = (await relay.post(f"{ROOT}/token", {"device_code": made["device_code"]})).json()
        token = got["token"]
        me = (await relay.call("GET", "/v1/me", token=token)).json()
        assert me["current_token"]["remote_owner"] is False
        r = await relay.call("GET", f"{base}/rs-mine/transcript", token=token)
        assert (r.status_code, r.json()["error"]["code"]) == (403, "permission_forbidden")
        r = await relay.post(f"{base}/rs-mine/permissions/q/answer",
                             {"decision": "allow", "source": "cockpit"}, token=token)
        assert (r.status_code, r.json()["error"]["code"]) == (403, "permission_forbidden")
        r = await relay.call("GET", f"{base}/rs-mine/transcript", token=owner)
        assert r.status_code == 200, r.text


@pytest.mark.parametrize(
    "ip,networks,expected",
    [
        (LISTED, "10.0.0.0/8", "active"),
        (OUTSIDE, "10.0.0.0/8", "pending"),
        (LISTED, "", "pending"),
    ],
)
async def test_account_with_status_auto(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, ip: str, networks: str, expected: str
) -> None:
    async with relay_at(monkeypatch, tmp_path, SW_AUTO_ACTIVATE_NETWORKS=networks) as relay:
        for i in range(12):  # the caller is the admin: no per-address limit
            r = await relay.post(
                "/v1/accounts", {"name": f"u{i}", "status": "auto", "created_by": "cockpit"},
                ip=ip, token=ADMIN)
            assert r.status_code == 201, r.text
            assert (r.json()["status"], r.json()["created_by"]) == (expected, "cockpit")
        events = await relay.events(r.json()["account_id"])
        kept = [(e["kind"], e["data"]) for e in events if e["kind"] == "account.auto_activated"]
        assert kept == ([("account.auto_activated", {"ip": ip})] if expected == "active" else [])


async def test_status_auto_is_for_creation_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    async with relay_at(monkeypatch, tmp_path) as relay:
        r = await relay.post("/v1/accounts", {"name": "plain"}, ip=OUTSIDE, token=ADMIN)
        assert r.json()["status"] == "active"
        aid = r.json()["account_id"]
        r = await relay.call("PATCH", f"/v1/accounts/{aid}", json={"status": "auto"},
                             token=ADMIN)
        assert (r.status_code, r.json()["error"]["code"]) == (400, "invalid_request")
        assert await relay.events(aid) == []
        r = await relay.post("/v1/accounts", {"name": "Plain", "status": "auto"}, token=ADMIN)
        assert (r.status_code, r.json()["error"]["code"]) == (409, "account_name_taken")
        # A web page's request from a listed address proves nothing about its sender.
        r = await relay.post("/v1/accounts", {"name": "web", "status": "auto"}, token=ADMIN,
                             headers={"Origin": "http://intranet.example"})
        assert r.json()["status"] == "pending", r.text


@pytest.mark.parametrize(
    "name", ["Bob  Smith", "bob\u00a0smith", "Bob Sm\u200bith", "\uff22ob Smith"]
)
async def test_status_auto_for_a_look_alike_is_pending(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    async with relay_at(monkeypatch, tmp_path) as relay:
        await relay.account("Bob Smith")
        r = await relay.post("/v1/accounts", {"name": name, "status": "auto"}, token=ADMIN)
        assert (r.status_code, r.json()["status"]) == (201, "pending"), r.text
        assert await relay.events(r.json()["account_id"]) == []
        # the administrator's own accounts are made as asked
        r = await relay.post("/v1/accounts", {"name": "B\u200bob Smith"}, token=ADMIN)
        assert r.json()["status"] == "active", r.text


@pytest.mark.parametrize(
    "name",
    ["Bob\ufe0f", "Bob\u3164", "B\u043eb", "Jos\u00e9", "_bob", "b" * 65],
    ids=["variation selector", "hangul filler", "cyrillic o", "accent", "underscore", "long"],
)
async def test_status_auto_activates_plain_names_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    async with relay_at(monkeypatch, tmp_path) as relay:
        r = await relay.post("/v1/accounts", {"name": name, "status": "auto"}, token=ADMIN)
        assert (r.status_code, r.json()["status"]) == (201, "pending"), r.text
        assert await relay.events(r.json()["account_id"]) == []
