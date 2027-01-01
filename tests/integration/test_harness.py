"""The relay subprocess harness itself."""
from __future__ import annotations

import socket

import httpx
import pytest

from tests.integration import harness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_a_port_taken_in_between_does_not_stop_the_relay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A port that was free when picked may be taken before the relay binds."""
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        port = int(taken.getsockname()[1])
        monkeypatch.setattr(harness, "_free_port", lambda: port)
        async with harness.relay_subprocess() as base, httpx.AsyncClient() as c:
            assert base != f"http://127.0.0.1:{port}"
            assert (await c.get(f"{base}/healthz")).status_code == 200
