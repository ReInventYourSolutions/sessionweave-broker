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
    direct = client if peer is None else peer
    listed = direct if trusted and direct else "192.0.2.255"
    return {
        "type": "http",
        "client": None if client is None else (client, 1234),
        "headers": [(k.encode(), v.encode()) for k, v in (headers or {}).items()],
        "sw_peer": direct,
        "sw_peer_trusted": trusted,
        "sw_trust": PeerTrustMiddleware(None, listed).is_trusted,
    }


def run_through(
    *, trusted: str, peer: str, headers: dict[str, str] | list[tuple[str, str]] | None = None,
    type_: str = "http",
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
    pairs = headers.items() if isinstance(headers, dict) else headers or []
    s = {
        "type": type_,
        "client": (peer, 1234),
        "headers": [(k.encode(), v.encode()) for k, v in pairs],
    }
    asyncio.run(stack(s, nothing, nothing))
    return seen


NETS = nets("10.0.0.0/8")


def test_direct_client_on_a_listed_network_is_approved() -> None:
    assert may_auto_approve(scope(), NETS)


def test_no_networks() -> None:
    assert not may_auto_approve(scope(), ())


@pytest.mark.parametrize("header", ["origin", "sec-fetch-site"])
def test_a_browser_is_not_the_setup(header: str) -> None:
    assert not may_auto_approve(scope(headers={header: "x"}), NETS)


def test_the_headers_of_nodes_own_fetch_are_accepted() -> None:
    """What the setup command really sends (Node 20, captured from a socket)."""
    headers = {
        "host": "broker.example:8765", "connection": "keep-alive",
        "content-type": "application/json", "accept": "*/*", "accept-language": "*",
        "sec-fetch-mode": "cors", "user-agent": "node",
        "accept-encoding": "gzip, deflate", "content-length": "16",
    }
    assert may_auto_approve(scope(headers=headers), NETS)


FORWARDING = [
    "forwarded", "via", "x-real-ip", "true-client-ip", "cf-connecting-ip",
    "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "x-forwarded-anything",
    "x-original-forwarded-for", "x-client-ip", "x-cluster-client-ip", "fly-client-ip",
    "x-envoy-external-address", "x-forwarded",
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


def test_a_scope_without_our_middleware_is_refused() -> None:
    s = scope()
    del s["sw_peer"]
    assert not may_auto_approve(s, NETS)


PROXY = "172.28.0.10"
INNER = "172.28.0.11"
ONE = PROXY
TWO = f"{PROXY},{INNER}"
LAN = ("10.0.0.0/8", "fd00::/8")
LOOP = ("127.0.0.0/8",)


def xff(*values: str) -> list[tuple[str, str]]:
    return [("x-forwarded-for", v) for v in values]


def via(name: str, value: str, client: str = "10.1.2.3") -> list[tuple[str, str]]:
    return [*xff(client), (name, value)]


# trusted (SW_FORWARDED_ALLOW_IPS), direct peer, headers, listed networks, approved
CASES: dict[str, tuple[str, str, list[tuple[str, str]], tuple[str, ...], bool]] = {
    "one listed proxy": (ONE, PROXY, xff("10.1.2.3"), LAN, True),
    "two listed proxies": (TWO, PROXY, xff(f"10.1.2.3, {INNER}"), LAN, True),
    "two proxies, repeated headers": (TWO, PROXY, xff("10.1.2.3", INNER), LAN, True),
    "outside client, one proxy": (ONE, PROXY, xff("203.0.113.5"), LAN, False),
    "forged left entry": (ONE, PROXY, xff("10.9.9.9, 203.0.113.5"), LAN, False),
    "forged left, both listed": (ONE, PROXY, xff("10.9.9.9, 10.1.2.3"), LAN, False),
    "forged left, repeated headers": (ONE, PROXY, xff("10.9.9.9", "203.0.113.5"), LAN, False),
    "outer proxy not listed": (ONE, PROXY, xff("203.0.113.5, 10.0.0.9"), LAN, False),
    "every hop is a proxy": (TWO, PROXY, xff(INNER), ("172.16.0.0/12",), False),
    "direct client, no headers": (ONE, "10.1.2.3", [], LAN, True),
    "direct client writes its own": (ONE, "10.1.2.3", xff("10.1.2.3"), LAN, False),
    "mapped direct client": (ONE, "::ffff:10.1.2.3", [], LAN, True),
    "mapped hop": (ONE, PROXY, xff("::ffff:10.1.2.3"), LAN, True),
    "mapped outside hop": (ONE, PROXY, xff("::ffff:203.0.113.5"), LAN, False),
    # uvicorn does not match a mapped address with a listed IPv4 one, so the
    # client stays the proxy: refused.
    "mapped proxy peer": (ONE, f"::ffff:{PROXY}", xff("10.1.2.3"), LAN, False),
    "mapped inner hop": (TWO, PROXY, xff(f"10.1.2.3, ::ffff:{INNER}"), LAN, False),
    "hop with a port": (ONE, PROXY, xff("10.1.2.3:5555"), LAN, False),
    "hop unknown": (ONE, PROXY, xff("unknown, 10.1.2.3"), LAN, False),
    "empty hop": (ONE, PROXY, xff("10.1.2.3,"), LAN, False),
    "bracketed hop": (ONE, PROXY, xff("[fd00::7]"), LAN, False),
    "hop with a zone": (ONE, PROXY, xff("fd00::7%eth0"), LAN, False),
    "x-real-ip is the client": (ONE, PROXY, via("x-real-ip", "10.1.2.3"), LAN, True),
    "x-real-ip is a proxy": (TWO, PROXY, via("x-real-ip", INNER), LAN, True),
    "x-real-ip is another": (ONE, PROXY, via("x-real-ip", "203.0.113.5"), LAN, False),
    "x-real-ip is junk": (ONE, PROXY, via("x-real-ip", "junk"), LAN, False),
    "second x-real-ip is another": (
        ONE, PROXY, [*via("x-real-ip", "10.1.2.3"), ("x-real-ip", "203.0.113.5")], LAN, False),
    "cf-connecting-ip is another": (
        ONE, PROXY, via("cf-connecting-ip", "203.0.113.5"), LAN, False),
    "cf-connecting-ip is the client": (ONE, PROXY, via("cf-connecting-ip", "10.1.2.3"), LAN, True),
    "true-client-ip is another": (ONE, PROXY, via("true-client-ip", "203.0.113.5"), LAN, False),
    "forwarded names the client": (
        ONE, PROXY, via("forwarded", f'for=10.1.2.3;proto=https, For="{PROXY}"'), LAN, True),
    "forwarded ipv6 with a port": (
        ONE, PROXY, via("forwarded", 'for="[fd00::7]:4711"', "fd00::7"), LAN, True),
    "forwarded without for": (ONE, PROXY, via("forwarded", "proto=https"), LAN, False),
    "forwarded empty": (ONE, PROXY, via("forwarded", ""), LAN, False),
    "second forwarded without for": (
        ONE, PROXY, [*via("forwarded", "for=10.1.2.3"), ("forwarded", "proto=https")],
        LAN, False),
    "via of one proxy": (ONE, PROXY, via("via", "1.1 caddy"), LAN, True),
    "via of two, one proxy": (ONE, PROXY, via("via", "1.0 fred, 1.1 caddy"), LAN, False),
    "via repeated, one proxy": (
        ONE, PROXY, [*via("via", "1.0 fred"), ("via", "1.1 caddy")], LAN, False),
    "via of two, two proxies": (
        TWO, PROXY, [*xff(f"10.1.2.3, {INNER}"), ("via", "1.1 a, 1.1 b")], LAN, True),
    "via of three, two proxies": (
        TWO, PROXY, [*xff(f"10.1.2.3, {INNER}"), ("via", "1.1 a, 1.1 b, 1.1 c")], LAN, False),
    "x-original-forwarded-for is the client": (
        ONE, PROXY, via("x-original-forwarded-for", "10.1.2.3"), LAN, True),
    "x-original-forwarded-for names another": (
        ONE, PROXY, via("x-original-forwarded-for", "203.0.113.5, 10.1.2.3"), LAN, False),
    "x-client-ip is the client": (ONE, PROXY, via("x-client-ip", "10.1.2.3"), LAN, True),
    "x-client-ip is another": (ONE, PROXY, via("x-client-ip", "203.0.113.5"), LAN, False),
    "x-cluster-client-ip is another": (
        ONE, PROXY, via("x-cluster-client-ip", "203.0.113.5"), LAN, False),
    "fly-client-ip is a proxy": (TWO, PROXY, via("fly-client-ip", INNER), LAN, True),
    "fly-client-ip is another": (ONE, PROXY, via("fly-client-ip", "203.0.113.5"), LAN, False),
    "x-envoy-external-address is another": (
        ONE, PROXY, via("x-envoy-external-address", "203.0.113.5"), LAN, False),
    "x-envoy-external-address is junk": (
        ONE, PROXY, via("x-envoy-external-address", ""), LAN, False),
    "x-forwarded names the client": (
        ONE, PROXY, via("x-forwarded", "for=10.1.2.3;proto=https"), LAN, True),
    "x-forwarded is the client": (ONE, PROXY, via("x-forwarded", "10.1.2.3"), LAN, True),
    "x-forwarded names another": (
        ONE, PROXY, via("x-forwarded", "for=203.0.113.5"), LAN, False),
    "x-forwarded unreadable": (ONE, PROXY, via("x-forwarded", "proto=https"), LAN, False),
    "forwarded names another": (
        ONE, PROXY, via("forwarded", "for=203.0.113.5, for=10.1.2.3"), LAN, False),
    "forwarded hides the client": (ONE, PROXY, via("forwarded", "for=unknown"), LAN, False),
    **{
        f"{name} is another": (ONE, PROXY, via(name, "203.0.113.5"), LAN, False)
        for name in (
            "fastly-client-ip", "x-azure-clientip", "x-appengine-user-ip", "x-proxyuser-ip",
            "wl-proxy-client-ip")
    },
    **{
        f"{name} from a proxy that names no client": (
            ONE, PROXY, [(name, "10.1.2.3")], LAN, False)
        for name in (
            "fastly-client-ip", "x-azure-clientip", "x-appengine-user-ip", "x-proxyuser-ip",
            "wl-proxy-client-ip", "cdn-loop", "x-original-host", "x-arr-ssl",
            "x-envoy-internal")
    },
    **{
        f"{name} from a client that is no proxy": (
            ONE, "10.1.2.3", [(name, "10.1.2.3")], LAN, False)
        for name in (
            "fastly-client-ip", "cdn-loop", "x-original-host", "x-arr-ssl", "x-envoy-internal")
    },
    **{
        f"{name} through a trusted proxy does not say who added it": (
            ONE, PROXY, via(name, "true"), LAN, False)
        for name in ("x-original-host", "x-arr-ssl", "x-envoy-internal")
    },
    "cdn-loop of one proxy": (ONE, PROXY, via("cdn-loop", "cdn"), LAN, True),
    "cdn-loop of two, one proxy": (ONE, PROXY, via("cdn-loop", "far, near; v=1"), LAN, False),
    "cdn-loop repeated, one proxy": (
        ONE, PROXY, [*via("cdn-loop", "far"), ("cdn-loop", "near")], LAN, False),
    "cdn-loop of two, two proxies": (
        TWO, PROXY, [*xff(f"10.1.2.3, {INNER}"), ("cdn-loop", "a, b")], LAN, True),
    "a request id is not a proxy": (ONE, "10.1.2.3", [("x-request-id", "abc")], LAN, True),
    "trust 0.0.0.0/0": ("0.0.0.0/0", "203.0.113.5", xff("10.1.2.3"), LAN, False),
    "trust two halves": ("0.0.0.0/1,128.0.0.0/1", "203.0.113.5", xff("10.1.2.3"), LAN, False),
    "trust star": ("*", "203.0.113.5", xff("10.1.2.3"), LAN, False),
    "trust star, no headers": ("*", "10.1.2.3", [], LAN, False),
    "client is in the trusted set": ("10.0.0.0/8", "10.1.2.3", [], LAN, False),
    "local client, loopback listed": ("127.0.0.1", "127.0.0.1", [], LOOP, True),
    "mapped local client": ("127.0.0.1", "::ffff:127.0.0.1", [], LOOP, True),
    "local client, loopback not listed": ("127.0.0.1", "127.0.0.1", [], LAN, False),
    "loopback through a local proxy": ("127.0.0.1", "127.0.0.1", xff("127.0.0.1"), LOOP, False),
}


@pytest.mark.parametrize("case", CASES.values(), ids=CASES.keys())
def test_through_the_middlewares(
    case: tuple[str, str, list[tuple[str, str]], tuple[str, ...], bool],
) -> None:
    trusted, peer, headers, networks, approved = case
    got = run_through(trusted=trusted, peer=peer, headers=headers)
    assert may_auto_approve(got, nets(*networks)) is approved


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
