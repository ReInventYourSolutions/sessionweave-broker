"""The ``curl`` blocks of "Set up this machine", run as the skill serves them.

Each block runs in a shell of its own with a temporary ``HOME``, against a relay
(or a stand-in that answers what a test says) on 127.0.0.1. Nothing they print
may hold a token or a device code.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import stat
import subprocess
import threading
import time
from collections.abc import Iterator, Mapping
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


NO_NODE = "setup-without-node.md"


def blocks(no_node_md: str, base: str) -> list[str]:
    """The five blocks, their broker checked: nothing else may be contacted."""
    found = [
        b for b in re.findall(r"^```bash\n(.*?)^```", no_node_md, flags=re.M | re.S)
        if not b.startswith("cd ~ && npx ")
    ]
    assert len(found) == 5
    for block in found:
        assert re.findall(r"https?://[A-Za-z0-9.:-]+", block) == [base] * block.count("B=http")
        assert block.startswith(f"export LC_ALL=C\nB={base}; ")
    return found


class Machine:
    """A temporary HOME and the output of everything run in it."""

    def __init__(self, home: Path, shell: str, locale: str = "") -> None:
        self.env = {"HOME": str(home), "PATH": "/usr/bin:/bin"}
        if locale:
            self.env |= {"LANG": locale, "LC_ALL": locale}
        self.home = home
        self.shell = shell
        self.remote = home / ".sessionweave" / "remote"
        self.output = ""

    async def run(self, script: str) -> str:
        done = await asyncio.to_thread(
            subprocess.run, [self.shell, "-c", script], cwd=self.home, capture_output=True,
            text=True, errors="replace", timeout=60, env=self.env,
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
            served = await admin.get(f"/skill/references/{NO_NODE}")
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
    async with broker(tmp_path) as (admin, base, aid, (ask, poll, save, *_)):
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
    async with broker(tmp_path) as (admin, _, aid, (ask, poll, _save, reject, _)):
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


# ----- a token the user pasted -----


def pasted_block(paste: str, token: str) -> str:
    assert paste.count("\nPASTE_THE_TOKEN_HERE\n") == 1
    return paste.replace("PASTE_THE_TOKEN_HERE", token)


@pytest.mark.parametrize("shell", SHELLS)
async def test_a_pasted_token_is_checked_and_saved(tmp_path: Path, shell: str) -> None:
    async with broker(tmp_path) as (admin, base, aid, (*_, paste)):
        tokens = f"/v1/accounts/{aid}/tokens"
        ordinary = (await admin.post(tokens, json={"label": '"remote_owner":true'})).json()
        owner = (await admin.post(tokens, json={"label": "c", "remote_owner": True})).json()
        m = Machine(tmp_path, shell)
        printed = await m.run(pasted_block(paste, owner["token"]))
        assert "Nothing saved" in printed and "Cockpit token" in printed, printed
        assert "HTTP 401" in await m.run(pasted_block(paste, TOKEN))
        for bad in ("not a token", "swa_$(touch pwned)", "$(touch pwned)"):
            assert "Nothing saved" in await m.run(pasted_block(paste, bad)), bad
        assert not (tmp_path / "pwned").exists()
        assert not (m.remote / "config.json").exists()

        assert "Saved" in await m.run(pasted_block(paste, ordinary["token"]))
        assert m.config() == {"broker_url": base, "account_token": ordinary["token"]}
        assert m.left() == ["config.json"]
        again = pasted_block(paste, ordinary["token"])
        assert "Not saved" in await m.run(again)
        assert "Saved" in await m.run(again.replace("REPLACE=no", "REPLACE=yes"))
        m.assert_no_secret_printed()


# ----- against answers a test chooses -----


@contextlib.contextmanager
def stand_in(
    answers: Mapping[str, tuple[int, str | bytes]], asked: list[str] | None = None
) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers.get("content-length") or 0))
            wanted = self.command + " " + self.path.rsplit("/", 1)[-1]
            if asked is not None:
                asked.append(wanted)
            status, body = answers[wanted]
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body if isinstance(body, bytes) else body.encode())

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

    return blocks(render_skill(load_skill_reference(NO_NODE), base), base)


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
        ask, poll, save, *_ = bundled_blocks(base)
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
        ask, poll, save, reject, _ = bundled_blocks(base)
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
        ask, poll, save, *_ = bundled_blocks(base)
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
        ask, poll, _, reject, _ = bundled_blocks(base)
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
        ask, poll, *_ = bundled_blocks(first)
        await m.run(ask)
        await m.run(poll)
    with stand_in(answers) as second:
        ask, _, save, *_ = bundled_blocks(second)
        assert "another broker is dropped" in await m.run(ask)
        assert "Nothing to save" in await m.run(save)
        assert "config.json" not in m.left()
        m.assert_no_secret_printed()


def link_started(**over: Any) -> tuple[int, str]:
    return 201, compact({
        "device_code": DEVICE, "user_code": "BBBB-BBBB",
        "verification_url": "https://c.example/connect#code=BBBB-BBBB&broker=brk_1",
        "expires_in": 900, "status": "pending", **over})


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("locale", ["", "C.UTF-8"])
@pytest.mark.parametrize("field", ["token_id", "account_name"])
async def test_an_invalid_byte_neither_prints_the_token_nor_breaks_the_config(
    tmp_path: Path, shell: str, locale: str, field: str
) -> None:
    status, body = approved(**{field: "MARK"})
    answers: dict[str, tuple[int, str | bytes]] = {
        "POST device-logins": link_started(),
        "POST token": (status, body.encode().replace(b"MARK", b"a\xff"))}
    with stand_in(answers) as base:
        ask, poll, save, *_ = bundled_blocks(base)
        m = Machine(tmp_path, shell, locale)
        await m.run(ask)
        await m.run(poll)
        await m.run(save)
        assert m.config() == {"broker_url": base, "account_token": TOKEN}
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("locale", ["", "C.UTF-8"])
async def test_a_token_that_is_not_one_is_never_saved(
    tmp_path: Path, shell: str, locale: str
) -> None:
    status, body = approved(token="swa_abcMARK")
    answers: dict[str, tuple[int, str | bytes]] = {
        "POST device-logins": link_started(),
        "POST token": (status, body.encode().replace(b"MARK", b"\xff"))}
    with stand_in(answers) as base:
        ask, poll, save, *_ = bundled_blocks(base)
        m = Machine(tmp_path, shell, locale)
        await m.run(ask)
        assert "not be read" in await m.run(poll)
        assert "Nothing saved" in await m.run(save)
        assert "config.json" not in m.left()
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_only_a_plain_link_and_a_plain_name_are_printed(tmp_path: Path, shell: str) -> None:
    answers: dict[str, tuple[int, str | bytes]] = {
        "POST device-logins": link_started(), "POST token": approved()}
    with stand_in(answers) as base:
        ask, poll, *_ = bundled_blocks(base)
        m = Machine(tmp_path, shell, "C.UTF-8")
        assert "Open: https://c.example/connect#code=BBBB-BBBB&broker=brk_1" in await m.run(ask)
        for link in ("https://c.example/$(x)", "https://c.example/a b", "javascript:alert(1)",
                     "https://c.example/\u202e"):
            shutil.rmtree(m.remote)
            answers["POST device-logins"] = link_started(verification_url=link)
            printed = await m.run(ask)
            assert "Open:" not in printed and "Code: BBBB-BBBB" in printed, link
        status, body = approved(account_name="MARK" + "n" * 100)
        raw = b"a\x1b[2J\x07\x7f\xc2\x9b\\033]0;x"
        answers["POST token"] = (status, body.encode().replace(b"MARK", raw))
        printed = await m.run(poll)
        name = re.search(r"^account: (.*)$", printed, re.M)
        assert name and len(name.group(1)) <= 64, printed
        assert not {"\x1b", "\x07", "\x7f", "\x9b"} & set(printed), repr(printed)


@pytest.mark.parametrize("shell", SHELLS)
async def test_a_pending_request_is_shown_again_until_it_ends(tmp_path: Path, shell: str) -> None:
    answers = {"POST device-logins": link_started(),
               "POST token": (200, compact({"status": "pending"}))}
    asked: list[str] = []
    with stand_in(answers, asked) as base:
        ask, poll, *_ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        first = await m.run(ask)
        again = await m.run(ask)
        assert "still open" in again and asked.count("POST device-logins") == 1
        assert re.findall(r"^Open: .*$", again, re.M) == re.findall(r"^Open: .*$", first, re.M)
        # Older than its lifetime: a new one.
        then = time.time() - 16 * 60
        os.utime(m.remote / "curl-login.json", (then, then))
        await m.run(ask)
        assert asked.count("POST device-logins") == 2
        for over in ("expired", "denied"):
            answers["POST token"] = (200, compact({"status": over}))
            printed = await m.run(poll)
            assert over in printed and "only if the user asks" in printed
            await m.run(ask)
        assert asked.count("POST device-logins") == 4
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("body", [
    json.dumps({"status": "approved", "token": TOKEN, "account_name": "alice"}),  # not compact
    "<html>sign in</html>",
    compact({"status": "approved", "token_id": "tok_1"}),
])
async def test_an_answer_that_is_not_understood_is_kept(
    tmp_path: Path, shell: str, body: str
) -> None:
    answers = {"POST device-logins": link_started(), "POST token": (200, body)}
    asked: list[str] = []
    with stand_in(answers, asked) as base:
        ask, poll, save, *_ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        assert "not be read" in await m.run(poll)
        answers["POST token"] = (200, compact({"status": "expired"}))
        assert "not be read" in await m.run(poll)
        assert asked.count("POST token") == 1
        assert (m.remote / "curl-answer.json").read_text() == body
        assert "Nothing saved" in await m.run(save)
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_a_token_without_an_id_is_said_not_to_be_revoked(tmp_path: Path, shell: str) -> None:
    answers = {"POST device-logins": link_started(), "POST token": approved(token_id="a b/../c")}
    asked: list[str] = []
    with stand_in(answers, asked) as base:
        ask, poll, _, reject, _ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        await m.run(poll)
        printed = await m.run(reject)
        assert "NOT revoked" in printed and "My broker tokens" in printed
        assert not [a for a in asked if a.startswith("DELETE")]
        assert "curl-answer.json" in m.left()
        m.assert_no_secret_printed()


@pytest.mark.parametrize("shell", SHELLS)
async def test_a_401_counts_only_with_the_brokers_error_code(tmp_path: Path, shell: str) -> None:
    answers = {"POST device-logins": link_started(), "POST token": approved(),
               "DELETE tok_1": (401, "<html>sign in</html>")}
    with stand_in(answers) as base:
        ask, poll, _, reject, _ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        await m.run(poll)
        assert "NOT revoked" in await m.run(reject)
        assert "curl-answer.json" in m.left()
        answers["DELETE tok_1"] = error(401, "invalid_account_token")
        assert "Revoked" in await m.run(reject)
        assert m.left() == []
        m.assert_no_secret_printed()


WHOLE = approved()[1]


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("body", [
    json.dumps(json.loads(str(WHOLE))),  # spaced: holds a token
    str(WHOLE)[:str(WHOLE).index(TOKEN) + 12],  # cut inside the token
    str(WHOLE)[:str(WHOLE).index('"label"') - 4],  # cut inside the account name
    str(approved(account_name="")[1]),
    str(WHOLE).replace('"account_name":"alice",', ""),
])
async def test_an_unreadable_answer_is_never_dropped_or_called_nothing(
    tmp_path: Path, shell: str, body: str
) -> None:
    answers = {"POST device-logins": link_started(), "POST token": (200, body)}
    asked: list[str] = []
    with stand_in(answers, asked) as base:
        ask, poll, save, reject, _ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        kept = m.remote / "curl-answer.json"
        then = time.time() - 16 * 60
        os.utime(m.remote / "curl-login.json", (then, then))
        for block, word in [(poll, "not be read"), (ask, "not be read"),
                            (save, "Nothing saved"), (reject, "NOT revoked")]:
            printed = await m.run(block)
            assert word in printed, printed
            assert "may hold a live token" in printed and "My broker tokens" in printed
            assert f"rm -f {kept}" in printed
            assert "no approved login" not in printed
            assert kept.read_text() == body
        assert asked == ["POST device-logins", "POST token"]
        assert "config.json" not in m.left()
        m.assert_no_secret_printed()
        kept.unlink()
        await m.run(ask)
        assert asked.count("POST device-logins") == 2


@pytest.mark.parametrize("shell", SHELLS)
async def test_pending_says_what_to_do(tmp_path: Path, shell: str) -> None:
    answers = {"POST device-logins": link_started(),
               "POST token": (200, compact({"status": "pending"}))}
    with stand_in(answers) as base:
        ask, poll, *_ = bundled_blocks(base)
        m = Machine(tmp_path, shell)
        await m.run(ask)
        assert "ask the user to approve, then run this block again" in await m.run(poll)
