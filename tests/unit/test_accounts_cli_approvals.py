"""``sessionweave-accounts`` approval commands against the in-process app."""
from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from sessionweave import accounts_cli
from sessionweave.server import build_app
from tests.unit.test_accounts_cli_user_mode import ADMIN, _cli, _Proxy
from tests.unit.test_approvals_api import _ask, _launched, _mode


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_SESSION_CREATION", "account")
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "cli-appr.db"))
    with TestClient(build_app()) as tc:
        monkeypatch.setattr(
            accounts_cli, "_client",
            lambda url, token: contextlib.nullcontext(_Proxy(tc, token)),
        )
        for var in ("SW_URL", "SW_ADMIN_TOKEN", "SW_ACCOUNT_TOKEN"):
            monkeypatch.delenv(var, raising=False)
        yield tc


def test_list_approve_deny_and_mode(app: TestClient, capsys: pytest.CaptureFixture[str]) -> None:
    with _launched(app) as ctx:
        code, out, _ = _cli([f"--token={ctx.account}", "session-approval-mode", ctx.sid,
                             ctx.launch_id, "always"], capsys)
        assert code == 0 and out["mode"] == "always"
        a = _ask(app, ctx, description="rm \x1b[2J now").json()["request_id"]
        b = _ask(app, ctx).json()["request_id"]
        code, out, _ = _cli([f"--token={ctx.creator}", "session-approvals", ctx.sid], capsys)
        assert code == 0
        assert [r["request_id"] for r in out["requests"]] == [a, b]
        assert out["agents"][0]["launch_id"] == ctx.launch_id
        code, out, _ = _cli([f"--token={ctx.account}", "session-approve", ctx.sid, a,
                             "--reason", "fine"], capsys)
        assert code == 0 and out["status"] == "approved" and out["reason"] == "fine"
        code, out, _ = _cli(["--admin-token", ADMIN, "session-deny", ctx.sid, b], capsys)
        assert code == 0 and out["status"] == "denied"
        assert out["decided_by"]["role"] == "admin"
        code, out, _ = _cli([f"--token={ctx.account}", "session-approvals", ctx.sid, "--all"],
                            capsys)
        assert code == 0 and len(out["requests"]) == 2
        assert "\x1b" not in capsys.readouterr().out


def test_output_has_no_control_characters(app: TestClient,
                                          capsys: pytest.CaptureFixture[str]) -> None:
    with _launched(app) as ctx:
        assert _mode(app, ctx, "always").status_code == 200
        _ask(app, ctx, description="a\x1b[31mred\x9b")
        code = accounts_cli.main([f"--token={ctx.account}", "session-approvals", ctx.sid])
        out = capsys.readouterr().out
        assert code == 0 and "\x1b" not in out and "\x9b" not in out and "red" in out


def test_errors_and_credentials(app: TestClient, capsys: pytest.CaptureFixture[str]) -> None:
    with _launched(app) as ctx:
        code, _, err = _cli(["session-approvals", ctx.sid], capsys)
        assert code == 1 and "decider's credential" in err
        code, _, err = _cli([f"--token={ctx.agent}", "session-approvals", ctx.sid], capsys)
        assert code == 1 and "approval_forbidden" in err
        code, _, err = _cli([f"--token={ctx.account}", "session-approve", ctx.sid,
                             "agr_" + "0" * 16], capsys)
        assert code == 1 and "approval_not_found" in err
        code, _, err = _cli([f"--token={ctx.account}", "session-approval-mode", ctx.sid,
                             "nope", "auto"], capsys)
        assert code == 1 and "launch_not_found" in err
