"""The log of a real broker process: the INFO lines the guide promises are
written, and carry neither a code nor a token."""
from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest

from tests.integration.harness import relay_subprocess

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ADMIN = "adm-device-login-log"


async def test_a_denied_login_leaves_its_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SW_LOGIN_URL", raising=False)
    monkeypatch.delenv("SW_AUTO_ACTIVATE_NETWORKS", raising=False)
    log = tmp_path / "broker.log"
    env = {"SW_ADMIN_TOKEN": ADMIN, "SW_LOG_FILE": str(log)}
    async with relay_subprocess(env, persistence_db_path=str(tmp_path / "log.db")) as base:
        async with httpx.AsyncClient(base_url=base, timeout=10) as http:
            asked = (await http.post("/v1/device-logins", json={"hostname": "box"})).json()
            r = await http.post(
                "/v1/device-logins/deny", json={"user_code": asked["user_code"]},
                headers={"Authorization": f"Bearer {ADMIN}"})
            assert r.status_code == 200, r.text
        # The file is written by a thread.
        for _ in range(100):
            text = log.read_text(encoding="utf-8")
            if "device login denied" in text:
                break
            await asyncio.sleep(0.05)
    assert "INFO sessionweave.device_logins: device login created: address=127.0.0.1" in text
    assert "INFO sessionweave.device_logins: device login denied: address=127.0.0.1" in text
    code = asked["user_code"]
    for secret in (code, code.replace("-", ""), asked["device_code"], ADMIN, "swd_", "swa_"):
        assert secret not in text
    # Other libraries keep their level.
    assert " INFO httpx" not in text and " INFO mcp" not in text
