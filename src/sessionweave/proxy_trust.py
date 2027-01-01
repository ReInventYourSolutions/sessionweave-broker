"""Whether a request really comes from a network the administrator listed.

Automatic activation gives an account to whoever is on such a network. Behind a
proxy the broker does not know about, every client has the proxy's (often
internal) address, so anything that looks forwarded is refused unless trusted
proxies account for every hop up to the client. A proxy that adds no forwarding
header at all cannot be detected: it must not be on a listed network.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator, Sequence
from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network, ip_address
from typing import Any

from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

# Only a browser sends these; the setup on a machine does not. Not
# sec-fetch-mode: Node's own fetch, which the setup uses, sends it too.
_BROWSER_HEADERS = frozenset({b"origin", b"sec-fetch-site"})
# Headers in which a proxy names the client with one address.
_CLIENT_HEADERS = frozenset({
    b"x-real-ip", b"true-client-ip", b"cf-connecting-ip", b"x-original-forwarded-for",
    b"x-client-ip", b"x-cluster-client-ip", b"fly-client-ip", b"x-envoy-external-address",
    b"fastly-client-ip", b"x-azure-clientip", b"x-appengine-user-ip", b"x-proxyuser-ip",
    b"wl-proxy-client-ip",
})
# A proxy adds these, and they name nobody. Not x-request-id: clients send it
# themselves, to follow their own requests.
_UNSIGNED_MARKERS = frozenset({b"x-original-host", b"x-arr-ssl", b"x-envoy-internal"})
_PROXY_MARKERS = frozenset({b"via", b"cdn-loop"}) | _UNSIGNED_MARKERS
# In the syntax of Forwarded (x-forwarded: sometimes plain addresses).
_FORWARDED_HEADERS = frozenset({b"forwarded", b"x-forwarded"})
_PROXY_HEADERS = _CLIENT_HEADERS | _FORWARDED_HEADERS | _PROXY_MARKERS

_Address = IPv4Address | IPv6Address


class PeerTrustMiddleware:
    """Records who opened the connection, before the forwarded headers replace
    ``scope["client"]``: ``sw_peer`` is its address, ``sw_peer_trusted`` says it
    is listed in ``trusted`` (``SW_FORWARDED_ALLOW_IPS``; never with ``*``) and
    ``sw_trust`` is :meth:`is_trusted`. Must wrap uvicorn's
    ``ProxyHeadersMiddleware``."""

    def __init__(self, app: Any, trusted: str) -> None:
        self.app = app
        # uvicorn's own matcher, so "trusted" means here what it means there.
        self._trusted = ProxyHeadersMiddleware(app, trusted_hosts=trusted).trusted_hosts

    def is_trusted(self, host: str) -> bool:
        """``host``, or the IPv4 address it maps, is listed (with ``*``: any)."""
        if self._trusted.always_trust or host in self._trusted:
            return True
        ip = _address(host)
        return ip is not None and str(ip) in self._trusted

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "lifespan":
            client = scope.get("client")
            peer = client[0] if client else None
            scope["sw_peer"] = peer
            scope["sw_peer_trusted"] = (
                peer is not None and not self._trusted.always_trust and self.is_trusted(peer)
            )
            scope["sw_trust"] = self.is_trusted
        await self.app(scope, receive, send)


def _address(host: str) -> _Address | None:
    """``host`` as an address (an IPv4-mapped IPv6 one as IPv4), or None."""
    try:
        ip = ip_address(host)
    except ValueError:
        return None
    if isinstance(ip, IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def _hop(text: str) -> _Address | None:
    """A header entry that is a plain address: no port, brackets or zone."""
    return None if "%" in text else _address(text.strip())


def _forwarded_for(value: str) -> Iterator[_Address | None]:
    """The ``for=`` nodes of a ``Forwarded`` header (None: not an address)."""
    for pair in re.split("[,;]", value):
        key, _, node = pair.partition("=")
        if key.strip().lower() != "for":
            continue
        node = node.strip().strip('"')
        if node.startswith("["):  # [IPv6] with an optional port
            node, _, port = node[1:].partition("]")
            if port and not (port[0] == ":" and port[1:].isdigit()):
                yield None
                continue
        elif node.count(":") == 1:  # IPv4 with a port
            host, _, port = node.partition(":")
            node = host if port.isdigit() else node
        yield _hop(node)


def _proxies_name(
    headers: list[tuple[bytes, str]], client: _Address, trusted: Callable[[str], bool]
) -> bool:
    """Only trusted hops stand between the broker and ``client``, and no header
    names anyone else or shows a hop more."""
    hops = [
        _hop(entry)
        for name, value in headers
        if name == b"x-forwarded-for"
        for entry in value.split(",")
    ]
    if None in hops:
        return False
    seen = 1  # the peer, which the caller found trusted
    while hops and trusted(str(hops[-1])):
        hops.pop()
        seen += 1
    # More than one left: something before the client wrote its own entry, or
    # a proxy that is not listed stands in the way.
    if hops != [client]:
        return False
    # Via and CDN-Loop have one entry per proxy; the others do not say who added them.
    for counted in (b"via", b"cdn-loop"):
        if sum(len(value.split(",")) for name, value in headers if name == counted) > seen:
            return False
    if any(name in _UNSIGNED_MARKERS for name, _ in headers):
        return False
    for name, value in headers:
        if name == b"forwarded" or (name == b"x-forwarded" and "=" in value):
            named = list(_forwarded_for(value))
        elif name in _CLIENT_HEADERS or name == b"x-forwarded":
            named = [_hop(entry) for entry in value.split(",")]
        else:
            continue
        # A header that is there and names nobody is one we cannot read.
        if not named or any(
            ip is None or (ip != client and not trusted(str(ip))) for ip in named
        ):
            return False
    return True


def may_auto_approve(scope: Any, networks: Sequence[IPv4Network | IPv6Network]) -> bool:
    """True only when the request surely comes from one of ``networks``."""
    # Without our middleware nothing is known about the connection.
    if not networks or "sw_peer" not in scope:
        return False
    headers = [(name.lower(), value.decode("latin-1")) for name, value in scope["headers"]]
    names = {name for name, _ in headers}
    if names & _BROWSER_HEADERS:
        return False
    client = scope.get("client")
    ip = _address(client[0]) if client else None
    if ip is None or not any(ip in net for net in networks):
        return False
    trusted: Callable[[str], bool] = scope["sw_trust"]
    if names & _PROXY_HEADERS or any(n.startswith(b"x-forwarded-") for n in names):
        # Only a trusted proxy is believed, and never about another proxy.
        return (
            bool(scope["sw_peer_trusted"])
            and not trusted(client[0])
            and _proxies_name(headers, ip, trusted)
        )
    if scope["sw_peer_trusted"] or trusted(client[0]):
        # A proxy that does not say who its clients are, unless it is a
        # program on this host talking for itself.
        return ip.is_loopback and client[0] == scope["sw_peer"]
    return True
