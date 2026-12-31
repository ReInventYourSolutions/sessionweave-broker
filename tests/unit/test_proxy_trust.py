"""Whether a request really comes from a listed network (automatic activation)."""
from __future__ import annotations

import asyncio
import os
from ipaddress import IPv4Network, IPv6Network, ip_network
from typing import Any

import httpx
import pytest
import uvicorn
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from sessionweave import main
from sessionweave.proxy_trust import PeerTrustMiddleware, may_auto_approve
from tests.integration.accounts_fixtures import seeded_relay
from tests.integration.client import bearer


def nets(*cidrs: str) -> tuple[IPv4Network | IPv6Network, ...]:
    return tuple(ip_network(c) for c in cidrs)


def scope(
    client: str | None = "10.1.2.3",
    headers: dict[str, str] | None = None,
    peer: str | None = None,
    trusted: bool = False,
) -> dict[str, Any]:
    """A hand-made scope, as ``PeerTrustMiddleware`` leaves it."""
    return {
        "type": "http",
        "client": None if client is None else (client, 1234),
        "headers": [(k.encode(), v.encode()) for k, v in (headers or {}).items()],
        "sw_peer": client if peer is None else peer,
        "sw_peer_trusted": trusted,
    }


def run_through(
    *, trusted: str, peer: str, headers: dict[str, str] | None = None, type_: str = "http"
) -> dict[str, Any]:
    """The scope the app sees behind the two middlewares ``main`` installs."""
    seen: dict[str, Any] = {}

    async def app(s: Any, receive: Any, send: Any) -> None:
        seen.update(s)

    async def nothing(*_: Any) -> Any:
        return None

    stack = PeerTrustMiddleware(
        ProxyHeadersMiddleware(app, trusted_hosts=trusted),
        trusted,
    )
    s = scope(client=peer, headers=headers)
    del s["sw_peer"], s["sw_peer_trusted"]
    s["type"] = type_
    asyncio.run(stack(s, nothing, nothing))
    return seen


NETS = nets("10.0.0.0/8")


def test_direct_client_on_a_listed_network_is_approved() -> None:
    assert may_auto_approve(scope(), NETS)


def test_no_networks() -> None:
    assert not may_auto_approve(scope(), ())


@pytest.mark.parametrize("header", ["origin", "sec-fetch-site", "sec-fetch-mode"])
def test_a_browser_is_not_the_setup(header: str) -> None:
    assert not may_auto_approve(scope(headers={header: "x"}), NETS)


FORWARDING = [
    "forwarded", "via", "x-real-ip", "true-client-ip", "cf-connecting-ip",
    "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "x-forwarded-anything",
]


@pytest.mark.parametrize("header", FORWARDING)
def test_forwarding_header_from_an_untrusted_peer(header: str) -> None:
    assert not may_auto_approve(scope(headers={header: "x"}), NETS)


@pytest.mark.parametrize("header", [h for h in FORWARDING if h != "x-forwarded-for"])
def test_forwarding_header_without_x_forwarded_for(header: str) -> None:
    s = scope(headers={header: "x"}, peer="172.28.0.10", trusted=True)
    assert not may_auto_approve(s, NETS)


def test_forwarded_request_whose_client_is_still_the_proxy() -> None:
    s = scope(client="10.0.0.9", headers={"x-forwarded-for": ""}, trusted=True)
    assert not may_auto_approve(s, NETS)


def test_forwarded_request_without_our_middleware() -> None:
    s = scope(headers={"x-forwarded-for": "10.1.2.3"}, peer="172.28.0.10", trusted=True)
    del s["sw_peer"]
    assert not may_auto_approve(s, NETS)


def test_trusted_proxy_that_hides_its_clients() -> None:
    assert not may_auto_approve(scope(client="10.0.0.9", trusted=True), NETS)


@pytest.mark.parametrize("client", ["127.0.0.1", "::1", "::ffff:127.0.0.1"])
def test_trusted_loopback_peer_without_headers_is_a_local_client(client: str) -> None:
    assert may_auto_approve(scope(client=client, trusted=True), nets("127.0.0.0/8", "::1/128"))


@pytest.mark.parametrize(
    "client,expected",
    [
        ("10.1.2.3", True),
        ("::ffff:10.1.2.3", True),
        ("fd00::7", True),
        ("203.0.113.5", False),
        ("::ffff:203.0.113.5", False),
        ("2001:db8::1", False),
        ("not-an-address", False),
        ("", False),
        (None, False),
    ],
)
def test_client_address_must_be_listed(client: str | None, expected: bool) -> None:
    assert may_auto_approve(scope(client=client), nets("10.0.0.0/8", "fd00::/8")) is expected


def test_untrusted_proxy_is_never_auto_approved() -> None:
    # a proxy at 10.0.0.9, not in SW_FORWARDED_ALLOW_IPS: every client looks internal
    assert not may_auto_approve(run_through(trusted="127.0.0.1", peer="10.0.0.9",
        headers={"x-forwarded-for": "203.0.113.5"}), nets("10.0.0.0/8"))


def test_trusted_proxy_uses_the_real_client() -> None:
    assert may_auto_approve(run_through(trusted="172.28.0.10", peer="172.28.0.10",
        headers={"x-forwarded-for": "10.1.2.3"}), nets("10.0.0.0/8"))
    assert not may_auto_approve(run_through(trusted="172.28.0.10", peer="172.28.0.10",
        headers={"x-forwarded-for": "203.0.113.5"}), nets("10.0.0.0/8", "172.16.0.0/12"))


def test_wildcard_trust_never_auto_approves() -> None:
    assert not may_auto_approve(run_through(trusted="*", peer="203.0.113.5",
        headers={"x-forwarded-for": "10.1.2.3"}), nets("10.0.0.0/8"))


def test_middleware_records_the_direct_peer() -> None:
    s = run_through(trusted="172.28.0.0/16", peer="172.28.0.10", type_="websocket",
                    headers={"x-forwarded-for": "10.1.2.3"})
    assert s["sw_peer"] == "172.28.0.10" and s["sw_peer_trusted"] is True
    assert s["client"][0] == "10.1.2.3"
    s = run_through(trusted="127.0.0.1", peer="10.0.0.9")
    assert s["sw_peer"] == "10.0.0.9" and s["sw_peer_trusted"] is False


def test_main_installs_the_middlewares(monkeypatch: pytest.MonkeyPatch) -> None:
    ran: dict[str, Any] = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: ran.update(kw, app=app))
    monkeypatch.setattr(main, "setup_file_logging", lambda *a, **kw: None)
    monkeypatch.setattr(main, "install_uvicorn_log_filters", lambda: None)
    # cli() writes the option back into the environment; restore it afterwards.
    monkeypatch.setenv("SW_FORWARDED_ALLOW_IPS", "127.0.0.1")
    monkeypatch.setattr(
        "sys.argv", ["sessionweave", "--forwarded-allow-ips", "172.28.0.10"])
    main.cli()
    assert ran["proxy_headers"] is False
    assert isinstance(ran["app"], PeerTrustMiddleware)
    assert isinstance(ran["app"].app, ProxyHeadersMiddleware)
    assert "172.28.0.10" in ran["app"].app.trusted_hosts
    assert os.environ["SW_FORWARDED_ALLOW_IPS"] == "172.28.0.10"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_broker_still_takes_the_client_from_a_trusted_proxy(tmp_path) -> None:
    env = {"SW_FORWARDED_ALLOW_IPS": "127.0.0.1"}
    async with (
        seeded_relay(tmp_path, mode="account", env_extra=env) as s,
        httpx.AsyncClient(base_url=s.base) as c,
    ):
        headers = {**bearer(s.token), "X-Forwarded-For": "203.0.113.5"}
        r = await c.get("/v1/me/tokens", headers=headers)
        assert r.status_code == 200, r.text
        used = {t["label"]: t["last_used_ip"] for t in r.json()["tokens"]}
        assert used["t"] == "203.0.113.5"
