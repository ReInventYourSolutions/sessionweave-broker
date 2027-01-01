"""The log of a real broker process: the rare administrative actions of an open
broker are written, without paths, and no caller's text breaks a line."""
from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import httpx
import pytest

from tests.integration.harness import relay_subprocess
from tests.integration.test_agent_deploy import (
    KEY,
    V2,
    _def,
    _hello,
    _Launcher,
    _offline,
    _put,
    _recv,
    _status,
)
from tests.integration.test_launcher_browse import _answering, _ok_browse
from tests.integration.test_launcher_ws import _assert_key_in_use

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# Trusted from loopback by default, so this is the "client" of the lines; a header
# may carry bytes that act on a terminal.
FORGED = [(b"X-Forwarded-For", b"\x9bforged")]


async def _lines(log: Path, last: str) -> list[str]:
    """The lines of ``log``, once ``last`` is in it (a thread writes it)."""
    for _ in range(100):
        text = log.read_text(encoding="utf-8")
        if last in text:
            break
        await asyncio.sleep(0.05)
    return text.split("\n")


async def test_deploy_removal_forget_browse_and_processes_are_logged(tmp_path: Path) -> None:
    log = tmp_path / "broker.log"
    async with relay_subprocess(
        {"SW_LOG_FILE": str(log)}, persistence_db_path=str(tmp_path / "open.db")
    ) as base, httpx.AsyncClient(
        base_url=base, timeout=10, headers=FORGED
    ) as c:
        ws, _ = await _Launcher(base, None).connect()
        async with ws:
            await _recv(ws)  # definitions_index
            r = await _put(c, None, KEY, "obs", _def())
            assert r.status_code == 200, r.text
            await _recv(ws)  # definition_put
            await _status(ws, "obs", 1, "applied")
            async with _answering(ws, _ok_browse([])):
                r = await c.get(f"/v1/launchers/{KEY}/browse",
                                params={"path": "/srv/app/private-dir"})
                assert r.status_code == 200, r.text
            async with _answering(ws, _processes):
                r = await c.get(f"/v1/launchers/{KEY}/processes", params={"q": "private-query"})
                assert r.status_code == 200, r.text
            r = await c.delete(f"/v1/launchers/{KEY}/definitions/obs")
            assert r.status_code == 200, r.text
            await _offline(c, None, ws)
        assert (await c.delete(f"/v1/launchers/{KEY}")).status_code == 204
        lines = await _lines(log, "forgotten")
    text = "\n".join(lines)
    for expected in (
        r"INFO sessionweave\.deploy: definition\.deployed obs on lk_\S+ \('box.*'\) rev 1 from ",
        r"INFO sessionweave\.deploy: definition obs removal asked on lk_\S+ from ",
        r"INFO sessionweave\.deploy: machine lk_\S+ forgotten from ",
        r"INFO sessionweave\.machines_api: browse relayed to machine lk_\S+ \(client ",
        r"INFO sessionweave\.machines_api: process list relayed to machine lk_\S+ \(client ",
    ):
        assert re.search(expected, text), expected
    assert "private-dir" not in "\n".join(x for x in lines if " sessionweave." in x)
    assert "private-query" not in "\n".join(x for x in lines if " sessionweave." in x)
    # The broker's own lines; uvicorn's access line is not one of them.
    ours = "\n".join(x for x in lines if " sessionweave." in x)
    assert "\x9b" not in ours and ours.count("\\x9bforged") == 5


async def _processes(ws: object, msg: dict[str, object]) -> None:
    await ws.send(json.dumps({  # type: ignore[attr-defined]
        "type": "processes_result", "request_id": msg["request_id"], "ok": True,
        "processes": [], "next_cursor": None}))


async def test_a_key_in_use_is_logged_once_a_minute(tmp_path: Path) -> None:
    log = tmp_path / "broker.log"
    async with relay_subprocess(
        {"SW_LOG_FILE": str(log)}, persistence_db_path=str(tmp_path / "key.db")
    ) as base:
        ws, _ = await _Launcher(base, None).connect()
        async with ws:
            for _ in range(3):
                await _assert_key_in_use(base, None, _hello([], **V2))
            await _lines(log, "launcher key in use")
            await asyncio.sleep(0.3)
    text = log.read_text(encoding="utf-8")
    assert text.count("INFO sessionweave.launchers: launcher key in use") == 1
