"""``sessionweave-accounts definition-template`` against a relay on a real socket:
it needs no credential, and an empty Bearer header is not a legal one."""
from __future__ import annotations

import asyncio
import json

import pytest

from sessionweave import accounts_cli
from tests.integration.harness import relay_subprocess

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_definition_template_needs_no_credential(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for var in ("SW_URL", "SW_ADMIN_TOKEN", "SW_ACCOUNT_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    async with relay_subprocess() as base:
        code = await asyncio.to_thread(accounts_cli.main, [
            "--url", base, "definition-template", "coordinator", "--workdir", "/srv/coord"])
    out = capsys.readouterr()
    assert (code, out.err) == (0, "")
    assert "/srv/coord" in json.dumps(json.loads(out.out))
