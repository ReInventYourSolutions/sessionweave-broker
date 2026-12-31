"""The ``curl`` blocks of "Set up this machine", run as the skill serves them.

Each block runs in a shell of its own with a temporary ``HOME``, against a relay
(or a stand-in that answers what a test says) on 127.0.0.1. Nothing they print
may hold a token or a device code.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import re
import shutil
import stat
import subprocess
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration.harness import relay_subprocess

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ADMIN = "adm-token-xyz"
SHELLS = [s for s in ("bash", "dash") if shutil.which(s)]
TOKEN = "swa_" + "t" * 40
DEVICE = "swd_" + "d" * 40


def blocks(setup_md: str, base: str) -> list[str]:
    """The four blocks, their broker checked: nothing else may be contacted."""
    section = setup_md[setup_md.index("### Without Node"):setup_md.index("## 8.")]
    found = re.findall(r"^```bash\n(.*?)^```", section, flags=re.M | re.S)
    assert len(found) == 4
    for block in found:
        assert re.findall(r"https?://[A-Za-z0-9.:-]+", block) == [base] * block.count("B=http")
        assert block.startswith(f"B={base}; ")
    return found


class Machine:
    """A temporary HOME and the output of everything run in it."""

    def __init__(self, home: Path, shell: str) -> None:
        self.home = home
        self.shell = shell
        self.remote = home / ".sessionweave" / "remote"
        self.output = ""

    async def run(self, script: str) -> str:
        done = await asyncio.to_thread(
            subprocess.run, [self.shell, "-c", script], cwd=self.home, capture_output=True,
            text=True, timeout=60, env={"HOME": str(self.home), "PATH": "/usr/bin:/bin"},
        )
        out = done.stdout + done.stderr
        self.output += out
        return out

    def assert_no_secret_printed(self) -> None:
        assert "swa_" not in self.output and "swd_" not in self.output, self.output

    def config(self) -> dict[str, str]:
        path = self.remote / "config.json"
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        return dict(json.loads(path.read_text()))

    def left(self) -> list[str]:
        return sorted(p.name for p in self.remote.iterdir())


# ----- against the relay -----


@contextlib.asynccontextmanager
async def broker(tmp_path: Path) -> Any:
    env = {
        "SW_ADMIN_TOKEN": ADMIN, "SW_LOGIN_URL": "http://127.0.0.1:9/connect",
        "SW_PUBLIC_BASE_URL": "", "SW_AUTO_ACTIVATE_NETWORKS": "",
    }
    async with relay_subprocess(env, str(tmp_path / "relay.db")) as base:
        async with httpx.AsyncClient(
            base_url=base, timeout=10, headers={"authorization": f"Bearer {ADMIN}"}
        ) as admin:
            r = await admin.post("/v1/accounts", json={"name": "alice"})
            r.raise_for_status()
            served = await admin.get("/skill/references/setup.md")
            yield admin, base, r.json()["account_id"], blocks(served.text, base)


async def approve(admin: httpx.AsyncClient, printed: str, account_id: str) -> None:
    link = re.search(r"^Open: http://127\.0\.0\.1:9/connect#code=([A-Z-]{9})&", printed, re.M)
    code = re.search(r"^Code: ([A-Z-]{9})$", printed, re.M)
    assert link and code and link.group(1) == code.group(1), printed
    r = await admin.post(
        "/v1/device-logins/approve", json={"user_code": code.group(1), "account_id": account_id})
    r.raise_for_status()


@pytest.mark.parametrize("shell", SHELLS)
async def test_curl_blocks_connect_the_machine(tmp_path: Path, shell: str) -> None:
    async with broker(tmp_path) as (admin, base, aid, (ask, poll, save, _)):
        m = Machine(tmp_path, shell)
        printed = await m.run(ask)
        assert "already has a connection" not in printed
        assert "pending" in await m.run(poll)
        await approve(admin, printed, aid)
        assert "account: alice" in await m.run(poll)
        # The token is handed over once: asking again must not lose it.
        assert "account: alice" in await m.run(poll)
        assert "approved already" in await m.run(ask)
        assert "Saved" in await m.run(save)

        saved = m.config()
        assert saved["broker_url"] == base
        r = await admin.get("/v1/me", headers={"authorization": f"Bearer {saved['account_token']}"})
        assert r.status_code == 200 and r.json()["name"] == "alice"
        assert m.left() == ["config.json"]
        assert stat.S_IMODE(m.remote.stat().st_mode) == 0o700
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_curl_block_revokes_a_rejected_token(tmp_path: Path, shell: str) -> None:
    async with broker(tmp_path) as (admin, _, aid, (ask, poll, _save, reject)):
        m = Machine(tmp_path, shell)
        await approve(admin, await m.run(ask), aid)
        await m.run(poll)
        token = json.loads((m.remote / "curl-answer.json").read_text())["token"]
        assert stat.S_IMODE((m.remote / "curl-answer.json").stat().st_mode) == 0o600
        assert "Revoked" in await m.run(reject)
        r = await admin.get("/v1/me", headers={"authorization": f"Bearer {token}"})
        assert r.status_code == 401
        assert m.left() == []
        assert "Nothing to revoke" in await m.run(reject)
        m.assert_no_secret_printed()


# ----- against answers a test chooses -----


@contextlib.contextmanager
def stand_in(answers: dict[str, tuple[int, str]]) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers.get("content-length") or 0))
            status, body = answers[self.command + " " + self.path.rsplit("/", 1)[-1]]
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body.encode())

        do_DELETE = do_POST  # noqa: N815

        def log_message(self, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def bundled_blocks(base: str) -> list[str]:
    from sessionweave.skill_serve import load_skill_reference, render_skill

    return blocks(render_skill(load_skill_reference("setup.md"), base), base)


STARTED = (201, compact({"device_code": DEVICE, "user_code": "BBBB-BBBB",
                         "verification_url": None, "status": "pending"}))


def approved(**over: str) -> tuple[int, str]:
    return 200, compact({"status": "approved", "token": TOKEN, "token_id": "tok_1",
                         "account_id": "acc_1", "account_name": "alice", "label": "h", **over})


def error(status: int, code: str) -> tuple[int, str]:
    return status, compact({"error": {"code": code, "message": "no"}})


@pytest.mark.parametrize("shell", SHELLS)
async def test_hostile_answers_run_nothing_and_print_no_token(tmp_path: Path, shell: str) -> None:
    evil = "$(touch pwned)`touch pwned`';touch pwned;\"\\ \x1b[2J %s \n"
    answers = {
        "POST device-logins": (201, compact({
            "device_code": DEVICE, "user_code": evil, "verification_url": evil,
            "status": evil})),
        "POST token": approved(account_name=evil, label='x","token":"swa_fake', token_id="tok_1"),
    }
    with stand_in(answers) as base:
        ask, poll, save, _ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        await m.run(poll)
        await m.run(save)
        assert m.config()["account_token"] == TOKEN
        assert not (tmp_path / "pwned").exists()
        assert "\x1b" not in m.output
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    "status, code", [(409, "account_not_active"), (503, "device_login_failed")])
async def test_an_error_answer_is_named_and_nothing_is_saved(
    tmp_path: Path, shell: str, status: int, code: str
) -> None:
    answers = {"POST device-logins": STARTED, "POST token": (200, compact({"status": "pending"}))}
    with stand_in(answers) as base:
        ask, poll, save, reject = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        await m.run(poll)
        answers["POST token"] = error(status, code)
        printed = await m.run(poll)
        assert f"HTTP {status}" in printed and f"Error: {code}" in printed
        assert "pending" not in printed  # not the answer before this one
        assert "Nothing to save" in await m.run(save)
        assert "Nothing to revoke" in await m.run(reject)
        answers["POST device-logins"] = error(status, code)
        assert f"Error: {code}" in await m.run(ask)
        assert "config.json" not in m.left()
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_a_saved_connection_is_named_and_replaced_only_on_request(
    tmp_path: Path, shell: str
) -> None:
    with stand_in({"POST device-logins": STARTED, "POST token": approved()}) as base:
        ask, poll, save, _ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        m.remote.mkdir(parents=True)
        old = '{\n  "broker_url": "https://old.example",\n  "account_token": "swa_old"\n}\n'
        (m.remote / "config.json").write_text(old)
        assert "already has a connection: https://old.example" in await m.run(ask)
        await m.run(poll)
        assert "Not saved" in await m.run(save)
        assert (m.remote / "config.json").read_text() == old
        assert "REPLACE=no" in save
        await m.run(save.replace("REPLACE=no", "REPLACE=yes"))
        assert m.config() == {"broker_url": base, "account_token": TOKEN}
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_a_token_that_could_not_be_revoked_is_kept(tmp_path: Path, shell: str) -> None:
    answers = {"POST device-logins": STARTED, "POST token": approved(),
               "DELETE tok_1": error(503, "accounts_unavailable")}
    with stand_in(answers) as base:
        ask, poll, _, reject = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        await m.run(poll)
        assert "NOT revoked" in await m.run(reject)
        assert "curl-answer.json" in m.left()
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_an_approved_token_is_never_taken_to_another_broker(
    tmp_path: Path, shell: str
) -> None:
    answers = {"POST device-logins": STARTED, "POST token": approved()}
    m = Machine(tmp_path, shell)
    with stand_in(answers) as first:
        ask, poll, _, _ = bundled_blocks(first)
        await m.run(ask)
        await m.run(poll)
    with stand_in(answers) as second:
        ask, _, save, _ = bundled_blocks(second)
        assert "another broker is dropped" in await m.run(ask)
        assert "Nothing to save" in await m.run(save)
        assert "config.json" not in m.left()
        m.assert_no_secret_printed()
