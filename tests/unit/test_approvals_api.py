"""Approval REST routes against the in-process app (account mode) with a fake
launcher on the WebSocket and its agent joined with the launch credential."""
from __future__ import annotations

import contextlib
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from sessionweave.server import build_app
from tests.unit.test_accounts_cli_compositions import _Launcher, _prof
from tests.unit.test_accounts_cli_user_mode import ADMIN, _account

KEY = "lk_" + "d4" * 16


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_SESSION_CREATION", "account")
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "appr.db"))
    monkeypatch.setenv("SW_APPROVAL_TIMEOUT_S", "5")
    with TestClient(build_app()) as tc:
        yield tc


def _h(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@dataclass
class _Ctx:
    account: str  # the owner's account token
    account_id: str
    sid: str
    creator: str
    agent: str  # the launched agent's participant token
    agent_pid: str
    launch_id: str
    lnc: _Launcher

    def url(self, path: str = "") -> str:
        return f"/v1/sessions/{self.sid}{path}"


@contextlib.contextmanager
def _launched(app: TestClient) -> Iterator[_Ctx]:
    aid, token, _tid = _account(app)
    with app.websocket_connect("/v1/launchers/connect", headers=_h(token)) as ws:
        ws.send_json({"type": "hello", "machine": "node-a", "visibility": "personal",
                      "allowed_accounts": [], "protocol": 2, "launcher_key": KEY,
                      "features": [], "profiles": [_prof("worker")]})
        assert ws.receive_json()["type"] == "welcome"
        lnc = _Launcher(ws)
        made = app.post("/v1/sessions", headers=_h(token), json={})
        assert made.status_code in (200, 201), made.text
        sid, creator = made.json()["session_id"], made.json()["creator_token"]
        r = app.post(f"/v1/sessions/{sid}/agents", headers=_h(creator),
                     json={"task": "w", "launcher_key": KEY, "profile_id": "worker"})
        assert r.status_code == 202, r.text
        order = lnc.recv("launch")
        joined = app.post(f"/v1/sessions/{sid}/participants",
                          headers=_h(order["join_credential"]), json={"role": "x"}).json()
        yield _Ctx(token, aid, sid, creator, joined["participant_token"],
                   joined["participant_id"], r.json()["launch_id"], lnc)


def _ask(app: TestClient, ctx: _Ctx, token: str | None = None, **body: Any) -> Any:
    return app.post(ctx.url("/approvals"), headers=_h(token or ctx.agent),
                    json={"type": "network", "description": "fetch example.org", **body})


def _mode(app: TestClient, ctx: _Ctx, mode: str, token: str | None = None) -> Any:
    return app.put(ctx.url(f"/launches/{ctx.launch_id}/approval-mode"),
                   headers=_h(token or ctx.account), json={"mode": mode})


def _err(r: Any) -> str:
    return str(r.json()["error"]["code"])


def test_toml_profile_is_auto_then_always_approve_flow(app: TestClient) -> None:
    with _launched(app) as ctx:
        # no stored definition: a TOML profile, auto
        r = _ask(app, ctx)
        assert r.status_code == 201, r.text
        assert r.json()["status"] == "approved"
        assert r.json()["decided_by"] == {"role": "mode", "account_id": None}
        m = _mode(app, ctx, "always")
        assert m.status_code == 200, m.text
        assert m.json() == {"launch_id": ctx.launch_id, "participant_id": ctx.agent_pid,
                            "profile_id": "worker", "machine": "node-a",
                            "definition_mode": "auto", "types": [], "mode": "always"}
        r = _ask(app, ctx, description="token=hunter2 please")
        assert r.status_code == 201 and r.json()["status"] == "pending"
        assert "hunter2" not in r.text
        rid = r.json()["request_id"]
        listed = app.get(ctx.url("/approvals"), headers=_h(ctx.creator)).json()
        assert [x["request_id"] for x in listed["requests"]] == [rid]
        assert listed["agents"][0]["mode"] == "always"
        with ThreadPoolExecutor(1) as pool:
            fut = pool.submit(lambda: app.get(ctx.url(f"/approvals/{rid}?wait=10"),
                                              headers=_h(ctx.agent)))
            ok = app.post(ctx.url(f"/approvals/{rid}/approve"), headers=_h(ctx.account),
                          json={"reason": "go"})
            assert ok.status_code == 200, ok.text
            assert ok.json()["decided_by"] == {"role": "operator",
                                               "account_id": ctx.account_id}
            waited = fut.result(timeout=10)
        assert waited.status_code == 200 and waited.json()["status"] == "approved"
        again = app.post(ctx.url(f"/approvals/{rid}/deny"), headers=_h(ctx.creator), json={})
        assert again.status_code == 409 and _err(again) == "approval_decided"
        # the agent got approval.decided as a session event
        inbox = app.post(ctx.url("/participants/me/inbox/drain"), headers=_h(ctx.agent))
        assert "approval.decided" in inbox.text and rid in inbox.text
        # account events: no description
        ev = app.get("/v1/me/events", headers=_h(ctx.account)).json()["events"]
        kinds = [e["kind"] for e in ev if e["kind"].startswith("approval.")]
        # the auto approval at the start left no account event
        assert kinds == ["approval.mode", "approval.pending", "approval.decided"]
        assert "please" not in str(ev)


def test_deny_by_supervisor_and_switch_to_auto(app: TestClient) -> None:
    with _launched(app) as ctx:
        assert _mode(app, ctx, "always").status_code == 200
        sup = app.post(ctx.url("/supervisor-tokens"), headers=_h(ctx.creator), json={})
        assert sup.status_code == 201, sup.text
        sup_token = sup.json()["supervisor_token"]
        a, b = _ask(app, ctx).json(), _ask(app, ctx).json()
        d = app.post(ctx.url(f"/approvals/{a['request_id']}/deny"), headers=_h(sup_token),
                     json={"reason": "no"})
        assert d.status_code == 200 and d.json()["status"] == "denied"
        assert d.json()["decided_by"]["role"] == "supervisor"
        m = _mode(app, ctx, "auto", token=sup_token)
        assert m.status_code == 200 and m.json()["mode"] == "auto"
        got = app.get(ctx.url(f"/approvals/{b['request_id']}"), headers=_h(ctx.agent)).json()
        assert got["status"] == "approved" and got["decided_by"]["role"] == "mode"
        assert _ask(app, ctx).json()["status"] == "approved"
        # the admin decides too
        assert _mode(app, ctx, "definition", token=ADMIN).json()["mode"] == "definition"
        allr = app.get(ctx.url("/approvals?state=all"), headers=_h(ADMIN)).json()
        assert len(allr["requests"]) == 3


def test_pending_limit_is_429(app: TestClient) -> None:
    with _launched(app) as ctx:
        _mode(app, ctx, "always")
        for _ in range(5):
            assert _ask(app, ctx).status_code == 201
        r = _ask(app, ctx)
        assert r.status_code == 429 and _err(r) == "approval_pending_limit"


def test_forbidden_callers(app: TestClient) -> None:
    with _launched(app) as ctx:
        _mode(app, ctx, "always")
        rid = _ask(app, ctx).json()["request_id"]
        jt = app.post(ctx.url("/join-tokens"), headers=_h(ctx.creator), json={})
        assert jt.status_code == 201, jt.text
        other = app.post(ctx.url("/participants"), headers=_h(jt.json()["join_token"]),
                         json={"role": "y"}).json()["participant_token"]
        # a participant not launched cannot ask
        r = _ask(app, ctx, token=other)
        assert r.status_code == 403 and _err(r) == "approval_not_launched_agent"
        # nor can the creator ask
        r = _ask(app, ctx, token=ctx.creator)
        assert r.status_code == 403 and _err(r) == "approval_not_launched_agent"
        # another participant reads nobody else's request
        r = app.get(ctx.url(f"/approvals/{rid}"), headers=_h(other))
        assert r.status_code == 403 and _err(r) == "approval_forbidden"
        # participants (the agent included) are not deciders
        for tok in (other, ctx.agent):
            r = app.post(ctx.url(f"/approvals/{rid}/approve"), headers=_h(tok), json={})
            assert r.status_code == 403 and _err(r) == "approval_forbidden"
            r = app.get(ctx.url("/approvals"), headers=_h(tok))
            assert r.status_code == 403 and _err(r) == "approval_forbidden"
            r = _mode(app, ctx, "auto", token=tok)
            assert r.status_code == 403 and _err(r) == "approval_forbidden"
        r = app.get(ctx.url("/approvals"), headers=_h("nope"))
        assert r.status_code == 403
        pend = app.get(ctx.url("/approvals?state=all"), headers=_h(ctx.creator)).json()
        assert [x["request_id"] for x in pend["requests"]] == [rid]
        assert pend["requests"][0]["status"] == "pending"


def test_not_found_and_invalid(app: TestClient) -> None:
    with _launched(app) as ctx:
        r = app.get(ctx.url("/approvals/agr_" + "0" * 16), headers=_h(ctx.agent))
        assert r.status_code == 404 and _err(r) == "approval_not_found"
        r = app.post(ctx.url("/approvals/agr_x/approve"), headers=_h(ctx.creator), json={})
        assert r.status_code == 404 and _err(r) == "approval_not_found"
        r = _ask(app, ctx, type="")
        assert r.status_code == 400 and _err(r) == "approval_invalid"
        r = _ask(app, ctx, extra=1)
        assert r.status_code == 400 and _err(r) == "approval_invalid"
        r = app.get(ctx.url("/approvals/agr_x?wait=31"), headers=_h(ctx.agent))
        assert r.status_code == 400 and _err(r) == "approval_invalid"
        r = app.get(ctx.url("/approvals?state=x"), headers=_h(ctx.creator))
        assert r.status_code == 400 and _err(r) == "approval_invalid"
        r = _mode(app, ctx, "by_type")
        assert r.status_code == 400 and _err(r) == "approval_invalid"
        r = app.put(ctx.url("/launches/lch_nope/approval-mode"), headers=_h(ctx.creator),
                    json={"mode": "auto"})
        assert r.status_code == 404 and _err(r) == "launch_not_found"
        r = app.get("/v1/sessions/nope/approvals", headers=_h(ctx.creator))
        assert r.status_code == 404


def test_concurrent_approve_and_deny(app: TestClient) -> None:
    with _launched(app) as ctx:
        _mode(app, ctx, "always")
        rid = _ask(app, ctx).json()["request_id"]
        with ThreadPoolExecutor(2) as pool:
            futs = [pool.submit(lambda d=d: app.post(  # type: ignore[misc]
                ctx.url(f"/approvals/{rid}/{d}"), headers=_h(ctx.creator), json={}))
                for d in ("approve", "deny")]
            codes = sorted(f.result(timeout=10).status_code for f in futs)
        assert codes == [200, 409]


def test_agent_stopped_cancels_and_wakes(app: TestClient) -> None:
    with _launched(app) as ctx:
        _mode(app, ctx, "always")
        rid = _ask(app, ctx).json()["request_id"]
        with ThreadPoolExecutor(1) as pool:
            fut = pool.submit(lambda: app.get(ctx.url(f"/approvals/{rid}?wait=10"),
                                              headers=_h(ctx.creator)))
            r = app.delete(ctx.url(f"/participants/{ctx.agent_pid}"), headers=_h(ctx.creator))
            assert r.status_code == 200, r.text
            waited = fut.result(timeout=10)
        assert waited.json()["status"] == "cancelled"
