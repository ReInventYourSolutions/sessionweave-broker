"""``sessionweave-accounts`` composition commands (the operator, account token),
against the in-process app with a fake launcher on the WebSocket."""
from __future__ import annotations

import base64
import contextlib
import hashlib
import json
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from sessionweave import accounts_cli
from sessionweave.server import build_app
from tests.unit.test_accounts_cli_user_mode import ADMIN, _account, _cli, _Proxy

KEY = "lk_" + "c1" * 16
REPORT = b"# Report\nall good"


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_SESSION_CREATION", "account")
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "cli.db"))
    monkeypatch.setenv("SW_COMPOSITION_MIN_QUESTION_S", "1")
    with TestClient(build_app()) as tc:
        monkeypatch.setattr(
            accounts_cli, "_client",
            lambda url, token: contextlib.nullcontext(_Proxy(tc, token)),
        )
        for var in ("SW_URL", "SW_ADMIN_TOKEN", "SW_ACCOUNT_TOKEN"):
            monkeypatch.delenv(var, raising=False)
        yield tc


def _prof(pid: str, coordinator: bool = False) -> dict[str, Any]:
    return {"id": pid, "domain": "ops", "role": pid, "capabilities": [], "description": "",
            "runtime": "claude", "model": "", "access": {"preset": "reader"}, "limits": {},
            "max_instances": 2, "kind": "observer", "coordinator_capable": coordinator}


class _Launcher:
    """The fake launcher: reads frames, answers the report relays."""

    def __init__(self, ws: Any) -> None:
        self.ws = ws

    def recv(self, kind: str) -> dict[str, Any]:
        while True:
            msg: dict[str, Any] = self.ws.receive_json()
            if msg.get("type") == kind:
                return msg

    def answer(self, kind: str) -> None:
        msg = self.recv(kind)
        out: dict[str, Any] = {"type": kind + "_result", "request_id": msg["request_id"],
                               "ok": True}
        if kind == "report_info":
            out.update(size=len(REPORT), sha256=hashlib.sha256(REPORT).hexdigest())
        else:
            off, n = msg["offset"], msg["length"]
            out.update(data_b64=base64.b64encode(REPORT[off:off + n]).decode(),
                       eof=off + n >= len(REPORT))
        self.ws.send_json(out)


def _while(pool: ThreadPoolExecutor, fn: Callable[[], Any], serve: Callable[[], None]) -> Any:
    fut: Future[Any] = pool.submit(fn)
    serve()
    return fut.result(timeout=10)


@contextlib.contextmanager
def _composed(app: TestClient, capsys: pytest.CaptureFixture[str], tmp_path: Path
              ) -> Iterator[tuple[str, dict[str, Any], dict[str, Any], _Launcher]]:
    """(account token, start answer, coordinator join, launcher) of a running
    stays-active composition."""
    _aid, token, _tid = _account(app)
    with app.websocket_connect("/v1/launchers/connect",
                               headers={"Authorization": f"Bearer {token}"}) as ws:
        ws.send_json({"type": "hello", "machine": "node-a", "visibility": "personal",
                      "allowed_accounts": [], "protocol": 2, "launcher_key": KEY,
                      "features": ["composition"],
                      "profiles": [_prof("coord", True), _prof("obs")]})
        assert ws.receive_json()["type"] == "welcome"
        lnc = _Launcher(ws)
        definition = {
            "title": "t", "coordinator": {"launcher_key": KEY, "profile_id": "coord"},
            "team": [{"launcher_key": KEY, "profile_id": "obs"}], "goal": "g",
            "expected": "e",
            "end": {"mode": "ends_by_itself", "time_limit_s": 600, "grace_s": 60},
        }
        def_file = tmp_path / "def.json"
        def_file.write_text(json.dumps(definition))
        rc, out, err = _cli([f"--token={token}", "composition-start", str(def_file)], capsys)
        assert rc == 0, err
        assert out["state"] == "starting" and out["creator_token"]
        order = lnc.recv("launch")
        joined = app.post(f"/v1/sessions/{out['session_id']}/participants",
                          headers={"Authorization": f"Bearer {order['join_credential']}"},
                          json={"role": "x"}).json()
        yield token, out, joined, lnc


def test_composition_start_show_list_close_roundtrip(
        app: TestClient, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    with _composed(app, capsys, tmp_path) as (token, out, _joined, _lnc):
        cid = out["composition_id"]
        rc, shown, _ = _cli([f"--token={token}", "composition-show", cid], capsys)
        assert rc == 0 and shown["composition_id"] == cid and "questions" in shown
        rc, listed, _ = _cli([f"--token={token}", "compositions", "--state", "all"], capsys)
        assert [c["composition_id"] for c in listed["compositions"]] == [cid]
        rc, closed, _ = _cli([f"--token={token}", "composition-close", cid], capsys)
        assert rc == 0 and closed["ended_reason"] == "closed"


def test_composition_report_writes_only_the_text(
        app: TestClient, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    with _composed(app, capsys, tmp_path) as (token, out, joined, lnc), \
            ThreadPoolExecutor(1) as pool:
        cid = out["composition_id"]
        r = _while(pool, lambda: app.post(
            f"/v1/compositions/{cid}/report",
            headers={"Authorization": f"Bearer {joined['participant_token']}"},
            json={"session_id": out["session_id"]}), lambda: lnc.answer("report_info"))
        assert r.status_code == 200, r.text
        rc = _while(pool, lambda: accounts_cli.main([f"--token={token}", "composition-report",
                                                     cid]),
                    lambda: lnc.answer("report_read"))
        assert rc == 0 and capsys.readouterr().out == REPORT.decode()
        target = tmp_path / "report.md"
        rc = _while(pool, lambda: accounts_cli.main([f"--token={token}", "composition-report",
                                                     cid, "--out", str(target)]),
                    lambda: lnc.answer("report_read"))
        assert rc == 0 and target.read_bytes() == REPORT and capsys.readouterr().out == ""


def test_answer_extend_pause_resume_update_member_order(
        app: TestClient, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    with _composed(app, capsys, tmp_path) as (token, out, joined, lnc):
        cid, sid = out["composition_id"], out["session_id"]
        coord = {"Authorization": f"Bearer {joined['participant_token']}"}
        q = app.post(f"/v1/compositions/{cid}/questions", headers=coord,
                     json={"text": "go?", "options": ["yes", "no"]}).json()
        rc, ans, err = _cli([f"--token={token}", "composition-answer", cid, q["question_id"],
                             "--option", "0"], capsys)
        assert rc == 0 and ans["status"] == "answered", err
        rc, ext, _ = _cli([f"--token={token}", "composition-extend", cid, "600"], capsys)
        assert ext["extensions_used"] == 0  # the operator's extensions are not counted
        rc, paused, _ = _cli([f"--token={token}", "composition-pause", cid], capsys)
        assert paused["paused_by"] == "operator"
        rc, resumed, _ = _cli([f"--token={token}", "composition-resume", cid], capsys)
        assert resumed["paused"] is False
        goal = tmp_path / "goal.txt"
        goal.write_text("a new goal")
        rc, upd, err = _cli([f"--token={token}", "composition-update", cid, "--goal-file",
                             str(goal), "--time-limit", "3600"], capsys)
        assert rc == 0, err
        assert upd["definition"]["goal"] == "a new goal"
        assert upd["definition"]["end"]["time_limit_s"] == 3600
        assert upd["definition"]["end"]["grace_s"] == 60  # merged with the current end
        # a member launched by the coordinator, stopped by the operator
        r = app.post(f"/v1/sessions/{sid}/agents", headers=coord,
                     json={"task": "w", "launcher_key": KEY, "profile_id": "obs"})
        lid = r.json()["launch_id"]
        lnc.recv("launch")
        rc, od, err = _cli([f"--token={token}", "composition-order", cid, "--kind", "note",
                            "--target", "team", "--message", "hi"], capsys)
        assert rc == 0 and od == {"notes": []}, err  # nobody joined yet
        rc, st, err = _cli([f"--token={token}", "composition-member", cid, lid, "stop"], capsys)
        assert rc == 0 and st == {"launch_id": lid, "status": "failed"}, err


def test_composition_commands_need_account_token(
        app: TestClient, capsys: pytest.CaptureFixture[str]) -> None:
    rc, _, err = _cli(["--admin-token", ADMIN, "compositions"], capsys)
    assert rc == 1 and "account token" in err and ADMIN not in err
    rc, _, err = _cli(["--token", "swa_nope", "composition-show", "cmp_" + "0" * 16], capsys)
    assert rc == 1 and "swa_nope" not in err


def test_definition_template_prints_definition(
        app: TestClient, capsys: pytest.CaptureFixture[str]) -> None:
    rc, out, err = _cli(["definition-template", "coordinator", "--workdir", "/srv/app",
                         "--runtime", "opencode", "--run-as", "coord"], capsys)
    assert rc == 0, err
    d = out["definition"]
    assert d["kind"] == "observer" and d["runtime"] == "opencode" and d["run_as"] == "coord"
    rc, _, err = _cli(["definition-template", "coordinator", "--workdir", "rel"], capsys)
    assert rc == 1 and "invalid_request" in err


EVIL = "# Report\x1b]0;pwned\x07 \x1b[31mred\x9b\nline\ttab\n".encode()


def test_report_on_a_terminal_escapes_control_chars_raw_otherwise(
        app: TestClient, capsys: pytest.CaptureFixture[str], tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch) -> None:
    import sys

    monkeypatch.setattr(sys.modules[__name__], "REPORT", EVIL)
    with _composed(app, capsys, tmp_path) as (token, out, joined, lnc), \
            ThreadPoolExecutor(1) as pool:
        cid = out["composition_id"]
        _while(pool, lambda: app.post(
            f"/v1/compositions/{cid}/report",
            headers={"Authorization": f"Bearer {joined['participant_token']}"},
            json={"session_id": out["session_id"]}), lambda: lnc.answer("report_info"))
        # not a terminal: the raw bytes
        rc = _while(pool, lambda: accounts_cli.main([f"--token={token}", "composition-report",
                                                     cid]), lambda: lnc.answer("report_read"))
        assert rc == 0 and capsys.readouterr().out == EVIL.decode("utf-8", errors="replace")
        # a terminal: control characters escaped, newlines and tabs kept
        monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
        rc = _while(pool, lambda: accounts_cli.main([f"--token={token}", "composition-report",
                                                     cid]), lambda: lnc.answer("report_read"))
        shown = capsys.readouterr().out
        assert rc == 0 and "\x1b" not in shown and "\x07" not in shown
        assert "\\x1b]0;pwned\\x07" in shown and "\nline\ttab\n" in shown
        # --out keeps the exact bytes, terminal or not
        target = tmp_path / "r.md"
        rc = _while(pool, lambda: accounts_cli.main([f"--token={token}", "composition-report",
                                                     cid, "--out", str(target)]),
                    lambda: lnc.answer("report_read"))
        assert rc == 0 and target.read_bytes() == EVIL


def test_show_escapes_agent_text_in_json(
        app: TestClient, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    with _composed(app, capsys, tmp_path) as (token, out, joined, _lnc):
        cid = out["composition_id"]
        coord = {"Authorization": f"Bearer {joined['participant_token']}"}
        app.post(f"/v1/compositions/{cid}/alerts", headers=coord,
                 json={"level": "problem", "text": "boom \x1b[2J\x9b gone"})
        app.post(f"/v1/compositions/{cid}/questions", headers=coord,
                 json={"text": "q \x1b]0;x\x07?"})
        accounts_cli.main([f"--token={token}", "composition-show", cid])
        raw = capsys.readouterr().out
        assert "\x1b" not in raw and "\x07" not in raw and "\x9b" not in raw
        shown = json.loads(raw)
        assert shown["alerts"][0]["text"] == "boom \x1b[2J\x9b gone"
