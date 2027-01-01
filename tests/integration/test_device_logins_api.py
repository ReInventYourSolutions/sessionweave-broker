"""``/v1/device-logins``: who may call what, the answers, and what is never written."""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx2
import pytest

from tests.integration.client import bearer
from tests.integration.harness import relay_subprocess
from tests.integration.inproc import BASE, InProc, inproc_relay

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ADMIN = "adm-token-xyz"
ROOT = "/v1/device-logins"
URL = "https://cockpit.example.com/connect"
ROUTES = [
    ("POST", ROOT), ("POST", f"{ROOT}/token"), ("POST", f"{ROOT}/lookup"),
    ("POST", f"{ROOT}/approve"), ("POST", f"{ROOT}/deny"), ("GET", ROOT),
]


class Relay:
    def __init__(self, inproc: InProc, db: str) -> None:
        self.inproc = inproc
        self.db = db

    async def call(
        self, method: str, path: str, *, token: str | None = None, ip: str = "203.0.113.7",
        headers: dict[str, str] | None = None, **kw: Any,
    ) -> Any:
        transport = httpx2.ASGITransport(app=self.inproc.app, client=(ip, 5555))
        async with httpx2.AsyncClient(transport=transport, base_url=BASE) as http:
            r = await http.request(
                method, path, headers={**(bearer(token) if token else {}), **(headers or {})},
                **kw)
        assert r.headers.get("cache-control") == "no-store", (path, r.status_code)
        return r

    async def post(self, path: str, body: Any, **kw: Any) -> Any:
        return await self.call("POST", path, json=body, **kw)

    async def account(self, name: str) -> tuple[str, str, str]:
        """(account_id, ordinary token, remote_owner token)"""
        store = self.inproc.deps.accounts
        acc = await store.create(name)
        plain, _ = await store.create_token(acc.account_id, "plain")
        owner, _ = await store.create_token(acc.account_id, "cockpit", remote_owner=True)
        return acc.account_id, plain, owner


@contextlib.asynccontextmanager
async def relay_at(
    monkeypatch: pytest.MonkeyPatch, db: str, **env: str
) -> AsyncIterator[Relay]:
    monkeypatch.delenv("SW_LOGIN_URL", raising=False)
    monkeypatch.delenv("SW_AUTO_ACTIVATE_NETWORKS", raising=False)
    full = {"SW_ADMIN_TOKEN": ADMIN, "SW_LOGIN_URL": URL, **env}
    if db:
        full["SW_PERSISTENCE_DB_PATH"] = db
    async with inproc_relay(monkeypatch, full) as inproc:
        yield Relay(inproc, db)


@pytest.fixture
async def relay(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[Relay]:
    async with relay_at(monkeypatch, str(tmp_path / "dl.db")) as r:
        yield r


def error(r: Any) -> tuple[int, str]:
    body = r.json()
    assert set(body) == {"error"} and set(body["error"]) == {"code", "message"}, body
    return r.status_code, body["error"]["code"]


async def test_full_path_leaves_no_secret_behind(
    relay: Relay, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    aid, _, owner = await relay.account("alice")
    r = await relay.post(ROOT, {"hostname": "h1"})
    assert r.status_code == 201, r.text
    made = r.json()
    device, code = made["device_code"], made["user_code"]
    assert made["verification_url"] == f"{URL}#code={code}&broker={relay.inproc.deps.broker_id}"
    r = await relay.post(f"{ROOT}/token", {"device_code": device})
    assert (r.status_code, r.json()) == (200, {"status": "pending", "interval": 5})

    r = await relay.call("GET", ROOT, token=ADMIN)
    assert [q["user_code"] for q in r.json()["requests"]] == [code]
    r = await relay.post(f"{ROOT}/lookup", {"user_code": code}, token=owner)
    assert r.status_code == 200, r.text
    assert (r.json()["hostname"], r.json()["ip"]) == ("h1", "203.0.113.7")
    r = await relay.post(f"{ROOT}/approve", {"user_code": code.lower()}, token=owner)
    assert (r.status_code, r.json()) == (
        200, {"status": "approved", "account_id": aid, "account_name": "alice", "label": "h1"})
    assert error(await relay.post(f"{ROOT}/deny", {"user_code": code}, token=owner)) == (
        409, "device_login_decided")
    r = await relay.post(f"{ROOT}/token", {"device_code": device})
    assert r.status_code == 200, r.text
    token = r.json()["token"]
    me = await relay.inproc.http.get("/v1/me", headers=bearer(token))
    assert me.status_code == 200
    assert me.json()["current_token"]["remote_owner"] is False
    r = await relay.post(f"{ROOT}/token", {"device_code": device})
    assert r.json() == {"status": "expired"}

    secrets_ = [device, code, code.replace("-", ""), code.lower(), token]
    with contextlib.closing(sqlite3.connect(relay.db)) as conn:
        tables = [n for (n,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        stored = repr([conn.execute(f"SELECT * FROM {t}").fetchall() for t in tables])
    assert "account_events" in tables and "device_login.approved" in stored
    for secret in secrets_:
        assert secret not in caplog.text, secret
        assert secret not in stored, secret


async def test_who_may_approve(relay: Relay) -> None:
    aid, plain, owner = await relay.account("alice")
    other, _, _ = await relay.account("bob")
    code = (await relay.post(ROOT, {})).json()["user_code"]
    for path in ("lookup", "approve", "deny"):
        url = f"{ROOT}/{path}"
        r = await relay.post(url, {"user_code": code}, token=plain)
        assert error(r) == (403, "permission_forbidden")
        assert r.json()["error"]["message"] == (
            "only the Cockpit's token (remote_owner) or the relay admin can approve a machine")
        assert error(await relay.post(url, {"user_code": code})) == (401, "invalid_account_token")
        r = await relay.post(url, {"user_code": code}, token="swa_wrong")
        assert error(r) == (401, "invalid_account_token")
    r = await relay.post(f"{ROOT}/approve", {"user_code": code, "account_id": other}, token=owner)
    assert error(r) == (403, "permission_forbidden")
    r = await relay.post(f"{ROOT}/approve", {"user_code": code}, token=ADMIN)
    assert error(r) == (400, "invalid_request")
    r = await relay.post(
        f"{ROOT}/approve", {"user_code": code, "label": "x" * 65}, token=owner)
    assert error(r) == (400, "invalid_request")
    r = await relay.post(f"{ROOT}/approve", {"user_code": code, "account_id": aid}, token=ADMIN)
    assert r.status_code == 200, r.text
    # the list is for the admin only
    assert error(await relay.call("GET", ROOT, token=owner)) == (403, "permission_denied")
    assert error(await relay.call("GET", ROOT))[0] == 401


async def test_wrong_codes_are_counted_per_account_not_per_address(relay: Relay) -> None:
    _, _, alice = await relay.account("alice")
    _, _, bob = await relay.account("bob")
    for i in range(30):
        path = ("lookup", "approve", "deny")[i % 3]
        r = await relay.post(f"{ROOT}/{path}", {"user_code": "BBBB-BBBB"}, token=alice)
        assert error(r) == (404, "device_login_not_found")
    r = await relay.post(f"{ROOT}/lookup", {"user_code": "BBBB-BBBB"}, token=alice)
    assert error(r) == (429, "rate_limited")
    r = await relay.post(f"{ROOT}/lookup", {"user_code": "BBBB-BBBB"}, token=bob)
    assert error(r) == (404, "device_login_not_found")
    assert relay.inproc.deps.auth_limiter._buckets == {}


@pytest.mark.parametrize("path", ["", "/token", "/lookup", "/approve", "/deny"])
async def test_every_refused_body_has_a_code(relay: Relay, path: str) -> None:
    _, _, owner = await relay.account("alice")
    url = ROOT + path
    for raw in (b"{", b"[1]", b'"x"', b"\xff\xfe\x00", b"[" * 4000):
        r = await relay.call("POST", url, content=raw, token=owner)
        assert error(r) == (400, "invalid_request"), raw[:10]
    big = json.dumps({"label": "x" * 5000}).encode()
    r = await relay.call("POST", url, content=big, token=owner)
    assert error(r) == (413, "payload_too_large")

    async def chunks() -> AsyncIterator[bytes]:
        for _ in range(3):
            yield b" " * 2000

    r = await relay.call("POST", url, content=chunks(), token=owner)
    assert error(r) == (413, "payload_too_large")


async def test_missing_fields(relay: Relay) -> None:
    for body in ({}, {"device_code": 5}):
        assert error(await relay.post(f"{ROOT}/token", body)) == (400, "invalid_request")
    for path in ("lookup", "approve", "deny"):
        for body in ({}, {"user_code": 5}):
            r = await relay.post(f"{ROOT}/{path}", body, token=ADMIN)
            assert error(r) == (400, "invalid_request")
    r = await relay.post(f"{ROOT}/approve", {"user_code": "B", "account_id": 1}, token=ADMIN)
    assert error(r) == (400, "invalid_request")
    # an empty body is an empty request
    assert (await relay.call("POST", ROOT)).status_code == 201


async def test_over_the_broker_limit_is_not_cached(relay: Relay) -> None:
    r = await relay.call("POST", ROOT, content=b" " * 5_242_881)
    assert error(r) == (413, "payload_too_large")


async def test_an_unexpected_failure_has_a_code(
    relay: Relay, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def boom(*a: Any, **k: Any) -> Any:
        raise RuntimeError("disk")

    _, _, owner = await relay.account("alice")
    code = (await relay.post(ROOT, {})).json()["user_code"]
    monkeypatch.setattr(relay.inproc.deps.accounts, "list_tokens", boom)
    r = await relay.post(f"{ROOT}/approve", {"user_code": code}, token=owner)
    assert error(r) == (503, "persistence_failed")
    assert "disk" not in r.text


async def test_rate_limits_by_address(relay: Relay) -> None:
    for _ in range(10):
        assert (await relay.post(ROOT, {})).status_code == 201
    assert error(await relay.post(ROOT, {})) == (429, "device_login_limit")
    assert (await relay.post(ROOT, {}, ip="198.51.100.9")).status_code == 201


async def test_a_restart_forgets_the_requests(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    db = str(tmp_path / "restart.db")
    async with relay_at(monkeypatch, db) as first:
        device = (await first.post(ROOT, {})).json()["device_code"]
    async with relay_at(monkeypatch, db) as second:
        r = await second.post(f"{ROOT}/token", {"device_code": device})
        assert (r.status_code, r.json()) == (200, {"status": "expired"})


async def test_without_a_login_url(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    async with relay_at(monkeypatch, str(tmp_path / "nourl.db"), SW_LOGIN_URL="") as relay:
        r = await relay.post(ROOT, {"account_name": "carol"})
        made = r.json()
        assert made["verification_url"] is None and made["expires_in"] == 86_400
        assert made["user_code"]
        r = await relay.post(f"{ROOT}/lookup", {"user_code": made["user_code"]}, token=ADMIN)
        assert r.json()["account_name"] == "carol"


async def test_without_a_database(monkeypatch: pytest.MonkeyPatch) -> None:
    async with relay_at(monkeypatch, "") as relay:
        for method, path in ROUTES:
            for token in (None, ADMIN):
                r = await relay.call(method, path, token=token, json={})
                assert error(r) == (503, "accounts_unavailable"), path


@pytest.mark.parametrize("end", ["revoked", "expired"])
async def test_an_approval_does_not_outlive_the_token_that_gave_it(
    relay: Relay, end: str
) -> None:
    aid, _, _ = await relay.account("alice")
    store = relay.inproc.deps.accounts
    expires = int(time.time() * 1000) + 1000 if end == "expired" else None
    owner, meta = await store.create_token(
        aid, "short", remote_owner=True, expires_at_ms=expires)
    made = (await relay.post(ROOT, {})).json()
    r = await relay.post(f"{ROOT}/approve", {"user_code": made["user_code"]}, token=owner)
    assert r.status_code == 200, r.text
    if end == "revoked":
        await store.revoke_token(aid, meta.token_id)
    else:
        await asyncio.sleep(1.1)
    before = len(await store.list_tokens(aid))
    for _ in range(2):
        r = await relay.post(f"{ROOT}/token", {"device_code": made["device_code"]})
        assert (r.status_code, r.json()) == (200, {"status": "expired"})
    assert len(await store.list_tokens(aid)) == before


@pytest.mark.parametrize("web", [
    {"Origin": "https://evil.example"}, {"Origin": "null"},
    {"Sec-Fetch-Site": "cross-site"}, {"Sec-Fetch-Site": "same-origin"},
])
async def test_a_web_page_cannot_start_or_collect(relay: Relay, web: dict[str, str]) -> None:
    made = (await relay.post(ROOT, {})).json()
    await relay.post(f"{ROOT}/approve", {"user_code": made["user_code"]}, token=ADMIN)
    aid, _, _ = await relay.account("alice")
    await relay.post(
        f"{ROOT}/approve", {"user_code": made["user_code"], "account_id": aid}, token=ADMIN)
    manager = relay.inproc.deps.device_logins
    counted = (len(manager._creations._buckets), len(manager._polls._buckets))
    for path, body in ((ROOT, {}), (f"{ROOT}/token", {"device_code": made["device_code"]})):
        r = await relay.post(path, body, headers=web, ip="198.51.100.200")
        assert error(r) == (403, "permission_forbidden")
        assert r.json()["error"]["message"] == (
            "this call is for a program on the machine, not for a web page")
    assert (len(manager._creations._buckets), len(manager._polls._buckets)) == counted
    assert manager.list_pending() == []
    r = await relay.post(f"{ROOT}/token", {"device_code": made["device_code"]})
    assert r.json()["status"] == "approved"


async def test_the_preflight_promises_nothing_to_web_pages(relay: Relay) -> None:
    ask = {"Origin": "https://evil.example", "Access-Control-Request-Method": "POST"}
    for path in (ROOT, f"{ROOT}/token"):
        r = await relay.inproc.http.options(path, headers=ask)
        assert "access-control-allow-origin" not in r.headers, path
    r = await relay.inproc.http.options(f"{ROOT}/lookup", headers=ask)
    assert r.headers["access-control-allow-origin"] == "*"


@pytest.mark.parametrize("path", ["", "/token", "/lookup", "/approve", "/deny"])
async def test_a_client_gone_while_sending_is_not_an_error(
    relay: Relay, caplog: pytest.LogCaptureFixture, path: str
) -> None:
    caplog.set_level(logging.DEBUG)
    messages: list[dict[str, Any]] = [
        {"type": "http.request", "body": b"{", "more_body": True},
        {"type": "http.disconnect"},
    ]

    async def receive() -> dict[str, Any]:
        return messages.pop(0)

    async def send(message: Any) -> None:
        return None

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST",
        "scheme": "http", "path": ROOT + path, "raw_path": (ROOT + path).encode(),
        "query_string": b"", "root_path": "", "client": ("203.0.113.7", 1),
        "server": ("127.0.0.1", 8765),
        "headers": [(b"host", b"127.0.0.1:8765"), (b"authorization", f"Bearer {ADMIN}".encode())],
    }
    await relay.inproc.app(scope, receive, send)
    loud = [r for r in caplog.records
            if r.name.startswith("sessionweave") and (r.levelno > logging.DEBUG or r.exc_info)]
    assert loud == []


async def _revoke_mid_body(
    base: str, path: str, token: str, body: bytes, revoke: str
) -> tuple[int, bytes]:
    """Send the headers and part of ``body``, revoke the token, send the rest."""
    host, port = base.removeprefix("http://").split(":")
    reader, writer = await asyncio.open_connection(host, int(port))
    head = (
        f"POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    )
    writer.write(head.encode() + body[:5])
    await writer.drain()
    await asyncio.sleep(0.5)
    async with httpx2.AsyncClient(base_url=base) as http:
        assert (await http.delete(revoke, headers=bearer(ADMIN))).status_code == 204
    writer.write(body[5:])
    await writer.drain()
    answer = await asyncio.wait_for(reader.read(), 10)
    writer.close()
    return int(answer.split()[1]), answer


@pytest.mark.parametrize("action", ["lookup", "approve", "deny"])
async def test_a_token_revoked_while_the_body_arrives_decides_nothing(
    tmp_path: Path, action: str
) -> None:
    env = {"SW_ADMIN_TOKEN": ADMIN, "SW_LOGIN_URL": URL}
    async with relay_subprocess(
        env_overrides=env, persistence_db_path=str(tmp_path / "slow.db")
    ) as base:
        async with httpx2.AsyncClient(base_url=base) as http:
            acc = (await http.post(
                "/v1/accounts", json={"name": "alice"}, headers=bearer(ADMIN))).json()
            tokens = f"/v1/accounts/{acc['account_id']}/tokens"
            owner = (await http.post(
                tokens, json={"label": "c", "remote_owner": True}, headers=bearer(ADMIN))).json()
            made = (await http.post(ROOT, json={})).json()
            status, answer = await _revoke_mid_body(
                base, f"{ROOT}/{action}", owner["token"],
                json.dumps({"user_code": made["user_code"]}).encode(),
                f"{tokens}/{owner['token_id']}")
            assert status == 401 and b"invalid_account_token" in answer, answer
            pending = (await http.get(ROOT, headers=bearer(ADMIN))).json()["requests"]
            assert [p["user_code"] for p in pending] == [made["user_code"]]
