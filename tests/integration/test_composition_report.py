"""The report relay: the text is read from the coordinator's machine on
demand, checked against the recorded sha256, and never stored."""
from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.accounts_fixtures import ADMIN, seeded_relay
from tests.integration.client import bearer
from tests.integration.composition_fixtures import (
    CompLauncher,
    code,
    comp_def,
    comp_launcher,
    key,
    wait_state,
)
from tests.integration.harness import relay_subprocess

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _started(c: httpx.AsyncClient, la: CompLauncher, token: str | None,
                   **definition: Any) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    r = await c.post("/v1/compositions", json={"definition": comp_def(("coord", la),
                                                                      **definition)},
                     headers=bearer(token) if token else {})
    assert r.status_code == 201, r.text
    out = r.json()
    order = await la.expect("launch")
    joined = await la.join(c, order)
    await wait_state(c, out["composition_id"], "running", out["creator_token"])
    return out, order, joined


async def _deliver(c: httpx.AsyncClient, out: dict[str, Any],
                   joined: dict[str, Any]) -> httpx.Response:
    return await c.post(f"/v1/compositions/{out['composition_id']}/report",
                        headers=bearer(joined["participant_token"]),
                        json={"session_id": out["session_id"]})


@contextlib.asynccontextmanager
async def _relay(tmp_path: Path) -> AsyncIterator[tuple[Any, httpx.AsyncClient, CompLauncher]]:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c, \
            comp_launcher(s.base, key(1), token=s.token) as la:
        yield s, c, la


async def test_report_get_relays_chunks_and_checks_hash(tmp_path: Path) -> None:
    async with _relay(tmp_path) as (s, c, la):
        out, order, joined = await _started(c, la, s.token)
        cid = out["composition_id"]
        r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(out["creator_token"]))
        assert code(r) == (404, "report_not_delivered")
        body = ("é" * 200_000).encode()  # 400 000 bytes: 5 chunks of at most 96 KiB
        la.reports[order["launch_id"]] = body
        assert (await _deliver(c, out, joined)).status_code == 200
        await wait_state(c, cid, "ended", s.token)
        reads_before = len([f for f in la.frames if f["type"] == "report_read"])
        for token in (out["creator_token"], s.token, ADMIN):
            r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(token))
            assert r.status_code == 200 and r.content == body
            assert r.headers["content-type"].startswith("text/markdown")
            assert r.headers["x-report-seq"] == "1" and r.headers["x-report-partial"] == "false"
        reads = [f for f in la.frames if f["type"] == "report_read"][reads_before:]
        assert len(reads) == 15 and {f["length"] for f in reads} == {96 * 1024}
        # the report changed on the machine
        la.reports[order["launch_id"]] = b"other"
        r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(out["creator_token"]))
        assert code(r) == (409, "report_changed")
        # a launcher answering more bytes than recorded
        la.reports[order["launch_id"]] = body
        la.extra_bytes = 10
        r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(out["creator_token"]))
        assert code(r) == (502, "launcher_bad_reply")
        # the session is gone: the coordinator's token reaches nothing; nor does bob's
        for token in (joined["participant_token"], s.other_token, "garbage"):
            r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(token))
            assert code(r) == (404, "composition_not_found")
        # the report text never reached the composition or the account events
        comp = (await c.get(f"/v1/compositions/{cid}", headers=bearer(s.token))).json()
        events = (await c.get("/v1/me/events", headers=bearer(s.token))).json()
        assert "éé" not in json.dumps(comp) and "éé" not in json.dumps(events)


async def test_report_get_machine_offline_then_reconnect(tmp_path: Path) -> None:
    async with seeded_relay(tmp_path, mode="account") as s, \
            httpx.AsyncClient(base_url=s.base) as c:
        async with comp_launcher(s.base, key(1), token=s.token,
                                 profiles=None) as la:
            out, order, joined = await _started(
                c, la, s.token, end={"mode": "stays_active", "time_limit_s": None})
            la.reports[order["launch_id"]] = b"# Report\nall good"
            assert (await _deliver(c, out, joined)).status_code == 200
            secret = la.welcome["key_secret"]
        cid = out["composition_id"]
        r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(out["creator_token"]))
        assert code(r) == (409, "launcher_offline")
        async with comp_launcher(s.base, key(1), token=s.token, key_secret=secret) as la2:
            la2.reports[order["launch_id"]] = b"# Report\nall good"
            r = await c.get(f"/v1/compositions/{cid}/report",
                            headers=bearer(out["creator_token"]))
            assert r.status_code == 200 and r.text == "# Report\nall good"
            # the coordinator (still in the live session) may not read it
            r = await c.get(f"/v1/compositions/{cid}/report",
                            headers=bearer(joined["participant_token"]))
            assert code(r) == (403, "permission_denied")


async def test_open_mode_report_needs_creator_token(tmp_path: Path) -> None:
    db = str(tmp_path / "open.db")
    async with relay_subprocess(persistence_db_path=db) as base, \
            httpx.AsyncClient(base_url=base) as c, comp_launcher(base, key(1)) as la:
        out, order, joined = await _started(c, la, None)
        la.reports[order["launch_id"]] = b"r"
        assert (await _deliver(c, out, joined)).status_code == 200
        cid = out["composition_id"]
        r = await c.get(f"/v1/compositions/{cid}/report")
        assert code(r) == (403, "permission_denied")
        r = await c.post(f"/v1/compositions/{cid}/close")
        assert code(r) == (403, "permission_denied")
        r = await c.get(f"/v1/compositions/{cid}/report", headers=bearer(out["creator_token"]))
        assert r.status_code == 200 and r.text == "r"


async def test_definition_template_route() -> None:
    async with relay_subprocess() as base, httpx.AsyncClient(base_url=base) as c:
        r = await c.get("/v1/definition-templates/coordinator",
                        params={"workdir": "/srv/app", "runtime": "opencode"})
        assert r.status_code == 200, r.text
        d = r.json()["definition"]
        assert d["kind"] == "observer" and d["coordinator_capable"] is True
        assert d["runtime"] == "opencode" and d["workdir"] == "/srv/app"
        for params in ({"workdir": "rel"}, {}, {"workdir": "/x", "runtime": "nope"}):
            r = await c.get("/v1/definition-templates/coordinator", params=params)
            assert code(r) == (400, "invalid_request")


async def test_report_bytes_served_exactly_as_hashed(tmp_path: Path) -> None:
    import hashlib

    async with _relay(tmp_path) as (s, c, la):
        out, order, joined = await _started(c, la, s.token)
        body = b"# R\n\xff\xfe not utf-8 \xc3\x28\n"
        la.reports[order["launch_id"]] = body
        assert (await _deliver(c, out, joined)).status_code == 200
        r = await c.get(f"/v1/compositions/{out['composition_id']}/report",
                        headers=bearer(out["creator_token"]))
        assert r.status_code == 200 and r.content == body
        assert hashlib.sha256(r.content).hexdigest() == r.headers["x-report-sha256"]
