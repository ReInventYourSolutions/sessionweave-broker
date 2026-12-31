"""Whether a request really comes from a network the administrator listed.

Automatic activation gives an account to whoever is on such a network. Behind a
proxy that the broker does not know about, every client has the proxy's (often
internal) address, so anything that looks forwarded is refused unless a trusted
proxy said who the client is.
"""

from __future__ import annotations

from collections.abc import Sequence
from ipaddress import IPv4Network, IPv6Address, IPv6Network, ip_address
from typing import Any

from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

# Only a browser sends these; the setup on a machine does not.
_BROWSER_HEADERS = frozenset({b"origin", b"sec-fetch-site", b"sec-fetch-mode"})
_PROXY_HEADERS = frozenset(
    {b"forwarded", b"via", b"x-real-ip", b"true-client-ip", b"cf-connecting-ip"}
)


class PeerTrustMiddleware:
    """Records who opened the connection, before the forwarded headers replace
    ``scope["client"]``: ``sw_peer`` is its address and ``sw_peer_trusted`` says
    it is listed in ``trusted`` (``SW_FORWARDED_ALLOW_IPS``). With ``*`` no peer
    is: the leftmost ``X-Forwarded-For`` entry is then believed, and anyone can
    write it. Must wrap uvicorn's ``ProxyHeadersMiddleware``."""

    def __init__(self, app: Any, trusted: str) -> None:
        self.app = app
        # uvicorn's own matcher, so "trusted" means here what it means there.
        self._trusted = ProxyHeadersMiddleware(app, trusted_hosts=trusted).trusted_hosts

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "lifespan":
            client = scope.get("client")
            peer = client[0] if client else None
            scope["sw_peer"] = peer
            scope["sw_peer_trusted"] = not self._trusted.always_trust and peer in self._trusted
        await self.app(scope, receive, send)


def _address(host: str) -> Any:
    """``host`` as an address (an IPv4-mapped IPv6 one as IPv4), or None."""
    try:
        ip = ip_address(host)
    except ValueError:
        return None
    if isinstance(ip, IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def may_auto_approve(scope: Any, networks: Sequence[IPv4Network | IPv6Network]) -> bool:
    """True only when the request surely comes from one of ``networks``."""
    if not networks:
        return False
    names = {name.lower() for name, _ in scope["headers"]}
    if names & _BROWSER_HEADERS:
        return False
    client = scope.get("client")
    host = client[0] if client else None
    if host is None:
        return False
    if names & _PROXY_HEADERS or any(n.startswith(b"x-forwarded-") for n in names):
        # Only a trusted proxy that named another client is believed.
        if (
            "sw_peer" not in scope
            or not scope.get("sw_peer_trusted")
            or b"x-forwarded-for" not in names
            or host == scope["sw_peer"]
        ):
            return False
    elif scope.get("sw_peer_trusted"):
        # A trusted proxy that does not say who its clients are.
        peer = _address(scope["sw_peer"])
        if peer is None or not peer.is_loopback:
            return False
    ip = _address(host)
    return ip is not None and any(ip in net for net in networks)
