"""``sessionweave-accounts`` remote-session commands against the in-process app."""
from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from sessionweave import accounts_cli
from sessionweave.server import build_app
from tests.unit.test_accounts_cli_user_mode import ADMIN, _account, _cli, _Proxy


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_SESSION_CREATION", "account")
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "cli-rs.db"))
    with TestClient(build_app()) as tc:
        monkeypatch.setattr(
            accounts_cli, "_client",
            lambda url, token: contextlib.nullcontext(_Proxy(tc, token)),
        )
        for var in ("SW_URL", "SW_ADMIN_TOKEN", "SW_ACCOUNT_TOKEN"):
            monkeypatch.delenv(var, raising=False)
        yield tc


def _reg(app: TestClient, token: str, **body: Any) -> dict[str, Any]:
    r = app.post("/v1/remote-sessions", headers={"Authorization": f"Bearer {token}"}, json={
        "runtime": "pi", "agent_label": "pi@box", "machine": "box",
        "inbound": True, "permissions": False, **body})
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()
    return out


def _post(app: TestClient, reg: dict[str, Any], entries: list[dict[str, Any]]) -> None:
    r = app.post(f"/v1/remote-sessions/{reg['rsid']}/transcript",
                 headers={"Authorization": f"Bearer {reg['participant_token']}"},
                 json={"entries": entries})
    assert r.status_code == 200, r.text


def test_list_rename_transcript_and_send(app: TestClient,
                                         capsys: pytest.CaptureFixture[str]) -> None:
    aid, tok, _ = _account(app)
    owner = app.post(f"/v1/accounts/{aid}/tokens", json={"label": "cockpit", "remote_owner": True},
                     headers={"Authorization": f"Bearer {ADMIN}"}).json()["token"]
    reg = _reg(app, tok, name="box1")
    reg["rsid"] = reg["remote_session_id"]
    code, out, _ = _cli([f"--token={tok}", "remote-sessions"], capsys)
    assert code == 0 and [e["remote_session_id"] for e in out["remote_sessions"]] == ["rs-box1"]

    _post(app, reg, [{"role": "assistant", "text": "a\x1b[31mred\x9b done", "ts_ms": 1}])
    code, _, _ = _cli([f"--token={tok}", "remote-transcript", "rs-box1"], capsys)
    assert code == 0
    code = accounts_cli.main([f"--token={tok}", "remote-transcript", "rs-box1"])
    shown = capsys.readouterr().out
    assert code == 0 and "\x1b" not in shown and "\x9b" not in shown and "red" in shown
    code, out, _ = _cli([f"--token={tok}", "remote-transcript", "rs-box1", "--after", "5"],
                        capsys)
    assert code == 0 and out["entries"] == []

    code, out, _ = _cli([f"--token={tok}", "remote-rename", "rs-box1", "box2"], capsys)
    assert code == 0 and out["remote_session_id"] == "rs-box2"

    code, _, err = _cli([f"--token={owner}", "remote-send", "rs-box2", "hello"], capsys)
    assert code == 1 and "remote_session_unreachable" in err  # no events socket
    # an agent's token (no remote_owner) cannot send as the owner, with or without --from
    code, _, err = _cli([f"--token={tok}", "remote-send", "rs-box2", "hello"], capsys)
    assert code == 1 and "permission_forbidden" in err
    code, _, err = _cli([f"--token={tok}", "remote-send", "rs-box2", "hello", "--from", "rs-zzz"],
                        capsys)
    assert code == 1 and "permission_forbidden" in err
    code, _, err = _cli([f"--token={owner}", "remote-send", "rs-box1", "hello"], capsys)
    assert code == 1 and "remote_session_not_found" in err


def test_agent_text_in_listing_is_sanitized_and_credential_needed(
        app: TestClient, capsys: pytest.CaptureFixture[str]) -> None:
    _aid, tok, _ = _account(app)
    _reg(app, tok, name="x", agent_label="evil\x1b]0;pwn\x07", machine="m\x9bz")
    code = accounts_cli.main([f"--token={tok}", "remote-sessions"])
    out = capsys.readouterr().out
    assert code == 0 and "\x1b" not in out and "\x07" not in out and "\x9b" not in out
    code, _, err = _cli(["remote-sessions"], capsys)
    assert code == 1 and "account token is required" in err


def test_permissions_listing(app: TestClient, capsys: pytest.CaptureFixture[str]) -> None:
    _aid, tok, _ = _account(app)
    reg = _reg(app, tok, name="perm", permissions=True)
    r = app.post("/v1/remote-sessions/rs-perm/permissions",
                 headers={"Authorization": f"Bearer {reg['participant_token']}"},
                 json={"request_id": "p1", "tool": "Bash", "summary": "ls"})
    assert r.status_code == 201, r.text
    code, out, _ = _cli([f"--token={tok}", "remote-permissions", "rs-perm"], capsys)
    assert code == 0 and [q["request_id"] for q in out["permissions"]] == ["p1"]
    code, _, err = _cli([f"--token={tok}", "remote-permissions", "rs-nope"], capsys)
    assert code == 1 and "remote_session_not_found" in err
