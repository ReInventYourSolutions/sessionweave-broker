"""The /v1/info response gains a capabilities object the cockpit keys off."""
from __future__ import annotations

import httpx
import pytest

from tests.integration.harness import relay_subprocess


@pytest.mark.integration
@pytest.mark.asyncio
async def test_info_advertises_capabilities():
    async with relay_subprocess() as base:
        async with httpx.AsyncClient() as c:
            resp = await c.get(f"{base}/v1/info")
    assert resp.status_code == 200
    body = resp.json()
    caps = body.get("capabilities")
    assert isinstance(caps, dict)
    assert caps["firehose"] is True
    assert caps["supervisor_notes"] is True
    assert caps["session_delete"] is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_info_advertises_auth_model() -> None:
    """SDK clients use ``/v1/info.auth_model`` to detect the relay's
    authentication shape (issue #62). The relay advertises the scoped-token
    model: join tokens to enter, a secret participant token per participant,
    and creator / supervisor tokens for the people running the session.
    """
    async with relay_subprocess() as base:
        async with httpx.AsyncClient() as c:
            resp = await c.get(f"{base}/v1/info")
    assert resp.status_code == 200
    body = resp.json()
    assert body.get("auth_model") == "scoped-tokens-v1"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_info_advertises_agent_definitions(tmp_path) -> None:
    """``agent_definitions`` = the broker can store deployed definitions (a
    persistence DB); ``open_deploy`` = any LAN client may deploy (open mode
    with that DB); ``launcher_protocol`` = the launcher protocol it speaks."""
    from tests.integration.accounts_fixtures import seeded_relay

    async with relay_subprocess() as base, httpx.AsyncClient() as c:
        caps = (await c.get(f"{base}/v1/info")).json()["capabilities"]
    assert caps["launcher_protocol"] == 2
    assert caps["agent_definitions"] is False and caps["open_deploy"] is False
    db = str(tmp_path / "open.db")
    async with relay_subprocess(persistence_db_path=db) as base, httpx.AsyncClient() as c:
        caps = (await c.get(f"{base}/v1/info")).json()["capabilities"]
    assert caps["agent_definitions"] is True and caps["open_deploy"] is True
    async with seeded_relay(tmp_path, mode="account") as s, httpx.AsyncClient() as c:
        caps = (await c.get(f"{s.base}/v1/info")).json()["capabilities"]
    assert caps["agent_definitions"] is True and caps["open_deploy"] is False


@pytest.mark.integration
@pytest.mark.asyncio
async def test_info_advertises_device_login(tmp_path) -> None:
    """``device_login`` = a persistence DB and someone who can approve;
    ``login_url`` and ``broker_id`` let a machine point a user at the Cockpit."""
    url = "https://cockpit.example.com/connect"
    async with relay_subprocess(
        env_overrides={"SW_LOGIN_URL": url, "SW_ADMIN_TOKEN": "adm"},
        persistence_db_path=str(tmp_path / "dl.db"),
    ) as base, httpx.AsyncClient() as c:
        body = (await c.get(f"{base}/v1/info")).json()
    assert body["capabilities"]["device_login"] is True
    assert body["login_url"] == url
    assert body["broker_id"].startswith("brk_")
