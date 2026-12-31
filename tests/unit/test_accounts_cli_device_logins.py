"""``sessionweave-accounts device-login*``: the administrator approves a machine."""
from __future__ import annotations

import contextlib
import json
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
    assert rc == 0 and err.startswith("approving: ")
    assert out == {
        "status": "approved", "account_id": aid, "account_name": "Ada Lovelace",
        "label": "build-01",
    }
    approve = ("POST", "/v1/device-logins/approve",
               {"user_code": started["user_code"], "account_id": aid})
    # The code is looked up first; an id needs no account listing.
    waiting = ("GET", "/v1/device-logins", None)
    accounts = [] if by == "id" else [("GET", "/v1/accounts", None)]
    assert calls == [waiting, *accounts, approve]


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
    assert calls == [("GET", "/v1/device-logins", None), ("GET", "/v1/accounts", None)]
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


def _answering(monkeypatch: pytest.MonkeyPatch, **kw: Any) -> list[str]:
    """A server that answers every request with 200 and ``kw``; the methods asked."""
    asked: list[str] = []

    class _Other:
        def request(self, method: str, url: str, **_: Any) -> httpx.Response:
            asked.append(method)
            return httpx.Response(200, **kw)

    monkeypatch.setattr(accounts_cli, "_client", lambda u, t: contextlib.nullcontext(_Other()))
    return asked


@pytest.mark.parametrize("answer", [
    {"text": "<html>\x1b[2J"}, {"text": ""}, {"json": ["a list"]},
], ids=["a web page", "empty", "a list"])
@pytest.mark.parametrize("argv", [
    ["device-logins"], ["device-login-deny", "BCDF-GHJK"],
    ["device-login-approve", "BCDF-GHJK", "alice"],
    ["list"], ["tokens", "acc_1"], ["create", "alice"], ["token-revoke", "acc_1", "t"],
    ["token-create", "acc_1", "--label", "x"],
    ["token-create", "acc_1", "--label", "x", "--revoke", "t"],
    ["--token=swa_x", "me"], ["--token=swa_x", "remote-sessions"],
    ["--token=swa_x", "composition-update", "cmp_1", "--time-limit", "60"],
    ["definition-template", "coordinator", "--workdir", "/srv"],
], ids=" ".join)
def test_a_success_that_is_not_the_brokers_json_is_an_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    argv: list[str], answer: dict[str, Any],
) -> None:
    """A URL that is not the broker's: an error, no traceback, nothing on stdout."""
    asked = _answering(monkeypatch, **answer)
    assert accounts_cli.main(["--url", "http://web.test", "--admin-token", ADMIN, *argv]) == 1
    cap = capsys.readouterr()
    assert cap.out == ""
    assert cap.err == (
        "error: http://web.test did not answer as a broker does (HTTP 200): "
        "is SW_URL the broker?\n")
    assert set(asked) == {"GET"} or len(asked) == 1


@pytest.mark.parametrize("argv", [
    ["device-logins"], ["device-login-approve", "BCDF-GHJK", "alice"],
])
def test_json_without_the_requests_is_an_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    _answering(monkeypatch, json={})
    assert accounts_cli.main(["--admin-token", ADMIN, *argv]) == 1
    cap = capsys.readouterr()
    assert cap.out == "" and "is SW_URL the broker?" in cap.err


# ---------- approve shows what it approves ----------


def test_approve_shows_the_request_before_and_the_result_after(
    app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str]
) -> None:
    aid, _, _ = _account(app)
    code = _start(app, label="ci box", account_name="alice")["user_code"]
    typed = code.lower().replace("-", " ")
    assert accounts_cli.main(["--admin-token", ADMIN, "device-login-approve", typed, aid]) == 0
    cap = capsys.readouterr()
    assert cap.err == (
        'approving: hostname "build-01", label "ci box", address "testclient", '
        'asked for the account "alice"\n')
    # stdout stays one JSON document, for scripts.
    assert json.loads(cap.out)["status"] == "approved"
    assert [c[:2] for c in calls] == [
        ("GET", "/v1/device-logins"), ("POST", "/v1/device-logins/approve")]


def test_approve_of_a_code_that_is_not_listed(
    app: TestClient, calls: list[Call], capsys: pytest.CaptureFixture[str]
) -> None:
    aid, _, _ = _account(app)
    _start(app)
    rc, out, err = _run(capsys, "device-login-approve", "BCDF-GHJK", aid)
    assert (rc, out) == (1, None)
    assert err == (
        "error: no machine is waiting with the code BCDF-GHJK: it is wrong, expired or "
        "already used (see sessionweave-accounts device-logins)\n")
    assert [c[0] for c in calls] == ["GET"]


def test_approve_shows_a_strangers_text_safely(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    hostile = 'box\x1b[2J\x7f\x9b\nerror: fake'
    request = {"user_code": "BCDF-GHJK", "hostname": hostile, "label": hostile,
               "ip": "10.0.0.1", "account_name": None}

    class _Hostile:
        def request(self, method: str, url: str, **kw: Any) -> httpx.Response:
            body = {"requests": [request]} if method == "GET" else {"status": "approved"}
            return httpx.Response(200, json=body)

    monkeypatch.setattr(accounts_cli, "_client", lambda u, t: contextlib.nullcontext(_Hostile()))
    assert accounts_cli.main(
        ["--admin-token", ADMIN, "device-login-approve", "BCDFGHJK",
         "acc_0123456789abcdef"]) == 0
    err = capsys.readouterr().err
    assert "box" in err and "asked for the account none" in err
    assert not {"\x1b", "\x7f", "\x9b"} & set(err)
    assert err.count("\n") == 1


@pytest.mark.parametrize("content_type", ["text/html", "application/json", "text/plain", ""])
def test_a_report_that_is_not_markdown_is_an_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path,
    content_type: str,
) -> None:
    headers = {"content-type": content_type} if content_type else {}
    _answering(monkeypatch, content=b"<html>sign in</html>", headers=headers)
    target = tmp_path / "report.md"
    for extra in ([], ["--out", str(target)]):
        argv = ["--url", "http://web.test", "--token=swa_x", "composition-report", "cmp_1", *extra]
        assert accounts_cli.main(argv) == 1
        cap = capsys.readouterr()
        assert cap.out == "" and "is SW_URL the broker?" in cap.err
    assert not target.exists()
