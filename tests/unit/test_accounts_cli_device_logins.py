"""``sessionweave-accounts device-login*``: the administrator approves a machine."""
from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from starlette.testclient import TestClient

from sessionweave import accounts_cli
from sessionweave.server import build_app
from tests.unit.test_accounts_cli_user_mode import ADMIN, _account, _admin, _cli, _Proxy

Call = tuple[str, str, Any]


@pytest.fixture
def calls() -> list[Call]:
    return []


@pytest.fixture
def app(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, calls: list[Call]
) -> Iterator[TestClient]:
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "cli-dl.db"))
    monkeypatch.delenv("SW_LOGIN_URL", raising=False)
    monkeypatch.delenv("SW_AUTO_ACTIVATE_NETWORKS", raising=False)

    class _Recording(_Proxy):
        def request(self, method: str, url: str, **kw: Any) -> httpx.Response:
            calls.append((method, url, kw.get("json")))
            return super().request(method, url, **kw)

    with TestClient(build_app()) as tc:
        monkeypatch.setattr(
            accounts_cli, "_client",
            lambda url, token: contextlib.nullcontext(_Recording(tc, token)),
        )
        for var in ("SW_URL", "SW_ADMIN_TOKEN", "SW_ACCOUNT_TOKEN"):
            monkeypatch.delenv(var, raising=False)
        yield tc


def _start(tc: TestClient, **body: str) -> dict[str, Any]:
    r = tc.post("/v1/device-logins", json={"hostname": "build-01", **body})
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()
    return out


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, Any, str]:
    return _cli(["--admin-token", ADMIN, *argv], capsys)


def test_list(app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str]) -> None:
    code = _start(app, account_name="alice")["user_code"]
    rc, out, _ = _run(capsys, "device-logins")
    assert rc == 0
    assert calls == [("GET", "/v1/device-logins", None)]
    [req] = out["requests"]
    assert (req["user_code"], req["hostname"], req["account_name"]) == (code, "build-01", "alice")


@pytest.mark.parametrize("by", ["id", "name", "name in another case"])
def test_approve(
    app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str], by: str
) -> None:
    aid, _, _ = _account(app, "Ada Lovelace")
    _account(app, "Ada")
    started = _start(app)
    account = {"id": aid, "name": "Ada Lovelace", "name in another case": "ada lovelace"}[by]
    rc, out, err = _run(capsys, "device-login-approve", started["user_code"], account)
    assert (rc, err) == (0, "")
    assert out == {
        "status": "approved", "account_id": aid, "account_name": "Ada Lovelace",
        "label": "build-01",
    }
    approve = ("POST", "/v1/device-logins/approve",
               {"user_code": started["user_code"], "account_id": aid})
    # An id needs no listing; a name is looked up first.
    assert calls == ([approve] if by == "id" else [("GET", "/v1/accounts", None), approve])


def test_approve_with_a_label(
    app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str]
) -> None:
    aid, _, _ = _account(app)
    user_code = _start(app)["user_code"]
    rc, out, _ = _run(capsys, "device-login-approve", user_code, aid, "--label", "ci box")
    assert rc == 0 and out["label"] == "ci box"
    assert calls[-1][2] == {"user_code": user_code, "account_id": aid, "label": "ci box"}


@pytest.mark.parametrize(("name", "shown"), [
    ("bob", "bob"),
    ("Ada Lovelace", "'Ada Lovelace'"),
    # A prefix of an account's name is not that account.
    ("alic", "alic"),
])
def test_approve_for_a_missing_account(
    app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str], name: str, shown: str
) -> None:
    _account(app)
    rc, out, err = _run(capsys, "device-login-approve", _start(app)["user_code"], name)
    assert (rc, out) == (1, None)
    assert err == (
        f"error: no account named {name}; create it first: sessionweave-accounts create {shown}\n"
    )
    assert calls == [("GET", "/v1/accounts", None)]
    # Nothing was decided.
    assert len(app.get("/v1/device-logins", headers=_admin(app)).json()["requests"]) == 1


def test_approve_with_a_wrong_admin_token_says_so(
    app: TestClient, capsys: pytest.CaptureFixture[str]
) -> None:
    rc, _, err = _cli(
        ["--admin-token", "not-the-admin", "device-login-approve", "BCDF-GHJK", "alice"], capsys)
    assert rc == 1 and "permission_denied" in err


def test_deny(app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str]) -> None:
    started = _start(app)
    rc, out, _ = _run(capsys, "device-login-deny", started["user_code"])
    assert rc == 0 and out == {"status": "denied"}
    assert calls == [("POST", "/v1/device-logins/deny", {"user_code": started["user_code"]})]
    rc, _, err = _run(capsys, "device-login-deny", started["user_code"])
    assert rc == 1 and "device_login_decided" in err


@pytest.mark.parametrize("argv", [
    ["device-logins"], ["device-login-approve", "BCDF-GHJK", "alice"],
    ["device-login-deny", "BCDF-GHJK"],
])
def test_an_account_token_is_not_enough(
    app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    rc, _, err = _cli(["--token=swa_x", *argv], capsys)
    assert rc == 1 and "admin command" in err and calls == []


@pytest.mark.parametrize(("argv", "status"), [
    (["device-logins"], 200),
    (["device-logins"], 404),
    (["device-login-deny", "BCDF-GHJK"], 404),
    (["device-login-approve", "BCDF-GHJK", "acc_0123456789abcdef"], 404),
    (["device-login-approve", "BCDF-GHJK", "alice"], 404),
])
def test_output_has_no_control_characters(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    argv: list[str], status: int,
) -> None:
    """Whatever a broker answers: the machine's words are a stranger's."""
    hostile = "box\x1b[2J\x7f\x9b"
    body = (
        {"requests": [{"hostname": hostile}]} if status == 200
        else {"error": {"code": "x", "message": hostile}}
    )

    class _Hostile:
        def request(self, method: str, url: str, **kw: Any) -> httpx.Response:
            return httpx.Response(status, json=body)

    monkeypatch.setattr(accounts_cli, "_client", lambda u, t: contextlib.nullcontext(_Hostile()))
    accounts_cli.main(["--admin-token", ADMIN, *argv])
    cap = capsys.readouterr()
    printed = cap.out + cap.err
    assert "box" in printed
    assert not {"\x1b", "\x7f", "\x9b"} & set(printed)


def test_an_answer_that_is_not_json_is_printed_safely(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A URL that is not the broker's: no traceback, no control characters."""

    class _Page:
        def request(self, method: str, url: str, **kw: Any) -> httpx.Response:
            return httpx.Response(200, text="<html>\x1b[2J")

    monkeypatch.setattr(accounts_cli, "_client", lambda u, t: contextlib.nullcontext(_Page()))
    assert accounts_cli.main(["--admin-token", ADMIN, "device-logins"]) == 0
    assert capsys.readouterr().out == "<html>\\x1b[2J\n"
