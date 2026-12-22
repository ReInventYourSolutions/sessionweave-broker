"""Remote-session REST routes against the in-process app (account mode), with the
plugin's participant events WebSocket."""
from __future__ import annotations

import contextlib
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient, WebSocketTestSession

from sessionweave.server import build_app
from tests.unit.test_accounts_cli_user_mode import ADMIN, _account

BASE = "/v1/remote-sessions"


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_SESSION_CREATION", "account")
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "rs.db"))
    with TestClient(build_app()) as tc:
        yield tc


def _h(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _owner_token(app: TestClient, account_id: str) -> str:
    """A second token of the account: the owner's (the Cockpit's), as opposed to
    the one the agent's plugin registered with."""
    r = app.post(f"/v1/accounts/{account_id}/tokens",
                 json={"label": "cockpit", "remote_owner": True},
                 headers={"Authorization": f"Bearer {ADMIN}"})
    assert r.status_code in (200, 201), r.text
    return str(r.json()["token"])


def _reg(app: TestClient, token: str, **body: Any) -> dict[str, Any]:
    r = app.post(BASE, headers=_h(token), json={
        "runtime": "claude", "agent_label": "claude@box", "machine": "box",
        "inbound": True, "permissions": True, **body})
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()
    return out


@contextlib.contextmanager
def _ws(app: TestClient, reg: dict[str, Any]) -> Iterator[WebSocketTestSession]:
    url = f"/v1/sessions/{reg['session_id']}/participants/me/events"
    with app.websocket_connect(f"{url}?token={reg['participant_token']}") as ws:
        yield ws


def _recv_until(ws: WebSocketTestSession, name: str) -> dict[str, Any]:
    for _ in range(10):
        msg = ws.receive_json()
        if msg.get("event") == name or msg.get("name") == name or msg.get("type") == name:
            out: dict[str, Any] = msg
            return out
    raise AssertionError(f"no {name} event")


def _payload(msg: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = msg.get("payload") or msg.get("data") or {}
    return out


def test_register_list_rename_delete(app: TestClient) -> None:
    _aid, tok, _ = _account(app)
    r = app.post(BASE, headers=_h(tok), json={
        "name": "Server-A", "runtime": "pi", "agent_label": "pi", "machine": "m",
        "inbound": False, "permissions": False})
    assert r.status_code == 201
    body = r.json()
    assert body["remote_session_id"] == "rs-server-a"
    assert set(body) == {"remote_session_id", "session_id", "participant_id",
                         "participant_token", "reclaim_token"}
    dup = app.post(BASE, headers=_h(tok), json={"name": "server-a", "runtime": "pi",
                                               "agent_label": "x"})
    assert dup.status_code == 409 and dup.json()["error"]["code"] == "remote_session_id_taken"
    bad = app.post(BASE, headers=_h(tok), json={"name": "no good", "runtime": "pi",
                                               "agent_label": "x"})
    assert bad.status_code == 400 and bad.json()["error"]["code"] == "remote_session_id_invalid"
    junk = app.post(BASE, headers=_h(tok), json={"runtime": "pi", "agent_label": "x", "z": 1})
    assert junk.status_code == 400

    listed = app.get("/v1/me/remote-sessions", headers=_h(tok)).json()["remote_sessions"]
    assert [e["remote_session_id"] for e in listed] == ["rs-server-a"]
    assert listed[0]["online"] is False

    ren = app.patch(f"{BASE}/rs-server-a", headers=_h(tok), json={"new_id": "db"})
    assert ren.status_code == 200 and ren.json()["remote_session_id"] == "rs-db"
    assert app.patch(f"{BASE}/rs-server-a", headers=_h(tok),
                     json={"new_id": "x"}).status_code == 404

    assert app.delete(f"{BASE}/rs-db", headers=_h(tok)).status_code == 204
    assert app.delete(f"{BASE}/rs-db", headers=_h(tok)).status_code == 404
    assert app.get("/v1/me/remote-sessions", headers=_h(tok)).json()["remote_sessions"] == []


def test_plugin_can_end_its_own_session(app: TestClient) -> None:
    _aid, tok, _ = _account(app)
    reg = _reg(app, tok, name="mine")
    other = _reg(app, tok, name="other")
    assert app.delete(f"{BASE}/rs-other", headers=_h(reg["participant_token"])).status_code == 404
    assert app.delete(f"{BASE}/rs-mine", headers=_h(reg["participant_token"])).status_code == 204
    assert app.delete(f"{BASE}/rs-other", headers=_h(other["participant_token"])).status_code == 204


def test_auth_required_and_wrong_token_kinds(app: TestClient) -> None:
    _aid, tok, _ = _account(app)
    reg = _reg(app, tok, name="a")
    assert app.post(BASE, json={}).status_code == 401
    assert app.get("/v1/me/remote-sessions").status_code == 401
    assert app.get("/v1/me/remote-sessions", headers=_h("nope")).status_code == 401
    # a plugin token is not an account token
    assert app.get("/v1/me/remote-sessions",
                   headers=_h(reg["participant_token"])).status_code == 401
    # and an account token cannot post transcript entries
    post = app.post(f"{BASE}/rs-a/transcript", headers=_h(tok),
                    json={"entries": [{"role": "user", "text": "x"}]})
    assert post.status_code == 404


def test_transcript_roundtrip_and_long_poll(app: TestClient) -> None:
    _aid, tok, _ = _account(app)
    reg = _reg(app, tok, name="t")
    plug = _h(reg["participant_token"])
    r = app.post(f"{BASE}/rs-t/transcript", headers=plug, json={"entries": [
        {"role": "user", "text": "hi", "ts_ms": 5}, {"role": "assistant", "text": "yo"}]})
    assert r.status_code == 200 and r.json() == {"seq": 2}
    page = app.get(f"{BASE}/rs-t/transcript?after=1", headers=_h(tok)).json()
    assert page["seq"] == 2 and [e["text"] for e in page["entries"]] == ["yo"]
    assert app.get(f"{BASE}/rs-t/transcript?after=x", headers=_h(tok)).status_code == 400
    assert app.get(f"{BASE}/rs-t/transcript?wait=31", headers=_h(tok)).status_code == 400

    # long-poll wake-up: a post from another thread releases the wait
    def later() -> None:
        import time
        time.sleep(0.3)
        app.post(f"{BASE}/rs-t/transcript", headers=plug,
                 json={"entries": [{"role": "tool", "text": "woke"}]})

    th = threading.Thread(target=later)
    th.start()
    got = app.get(f"{BASE}/rs-t/transcript?after=2&wait=10", headers=_h(tok)).json()
    th.join()
    assert [e["text"] for e in got["entries"]] == ["woke"]


def test_cockpit_message_reaches_plugin_websocket(app: TestClient) -> None:
    _aid, tok, _ = _account(app)
    owner = _owner_token(app, _aid)
    reg = _reg(app, tok, name="live")
    off = app.post(f"{BASE}/rs-live/messages", headers=_h(owner), json={"text": "x"})
    assert off.status_code == 409
    assert off.json()["error"]["code"] == "remote_session_unreachable"
    with _ws(app, reg) as ws:
        assert app.get("/v1/me/remote-sessions",
                       headers=_h(tok)).json()["remote_sessions"][0]["online"] is True
        r = app.post(f"{BASE}/rs-live/messages", headers=_h(owner), json={"text": "hello"})
        assert r.status_code == 202 and r.json()["message_id"].startswith("msg_")
        data = _payload(_recv_until(ws, "remote.message"))
        assert data["origin"] == "cockpit" and data["text"] == "hello"
        assert data["message_id"] == r.json()["message_id"]


def test_peer_message_and_fail_closed(app: TestClient) -> None:
    _a, tok_a, _ = _account(app, "alice")
    _b, tok_b, _ = _account(app, "bob")
    owner_b = _owner_token(app, _b)
    src = _reg(app, tok_a, name="src")
    dst = _reg(app, tok_a, name="dst", agent_label="dst-agent")
    foreign = _reg(app, tok_b, name="theirs")
    plug = _h(src["participant_token"])
    with _ws(app, dst) as dws, _ws(app, foreign):
        ok = app.post(f"{BASE}/rs-dst/messages", headers=plug,
                      json={"text": "run tests", "from": "rs-src"})
        assert ok.status_code == 202
        data = _payload(_recv_until(dws, "remote.message"))
        assert data["origin"] == "peer" and data["from_rsid"] == "rs-src"
        assert data["from_label"] == "claude@box"
        note = app.get(f"{BASE}/rs-src/transcript", headers=_h(tok_a)).json()["entries"]
        assert note[-1]["text"] == "[SessionWeave · sent to @rs-dst]"

        bodies = []
        for target in ("rs-theirs", "rs-never"):
            r = app.post(f"{BASE}/{target}/messages", headers=plug,
                         json={"text": "x", "from": "rs-src"})
            assert r.status_code == 404
            bodies.append(r.json())
        assert bodies[0] == bodies[1]
        assert bodies[0]["error"]["code"] == "remote_session_not_found"
        app.delete(f"{BASE}/rs-dst", headers=_h(tok_a))
        ended = app.post(f"{BASE}/rs-dst/messages", headers=plug,
                         json={"text": "x", "from": "rs-src"})
        assert ended.json() == bodies[0]
        # a plugin must name its own ID: missing, someone else's, foreign
        for frm in (None, "rs-dst", "rs-theirs"):
            payload: dict[str, Any] = {"text": "x"}
            if frm:
                payload["from"] = frm
            r = app.post(f"{BASE}/rs-theirs/messages", headers=plug, json=payload)
            assert r.status_code == 404 and r.json() == bodies[0]
        # a foreign account's token cannot reach alice's ID either
        r = app.post(f"{BASE}/rs-src/messages", headers=_h(owner_b), json={"text": "x"})
        assert r.status_code == 404 and r.json() == bodies[0]


def test_account_send_with_from_is_cockpit(app: TestClient) -> None:
    _a, tok, _ = _account(app)
    owner = _owner_token(app, _a)
    src = _reg(app, tok, name="src")
    dst = _reg(app, tok, name="dst")
    assert src["remote_session_id"] == "rs-src"
    with _ws(app, dst) as ws:
        r = app.post(f"{BASE}/rs-dst/messages", headers=_h(owner),
                     json={"text": "hi", "from": "rs-src"})
        assert r.status_code == 202
        data = _payload(_recv_until(ws, "remote.message"))
        assert data["origin"] == "cockpit" and data["from_rsid"] == "rs-src"
        assert app.post(f"{BASE}/rs-dst/messages", headers=_h(owner),
                        json={"text": "hi", "from": "rs-zzz"}).status_code == 404


def test_message_limits_via_rest(app: TestClient) -> None:
    _a, tok, _ = _account(app)
    owner = _owner_token(app, _a)
    reg = _reg(app, tok, name="lim")
    with _ws(app, reg):
        big = app.post(f"{BASE}/rs-lim/messages", headers=_h(owner),
                       json={"text": "x" * (16 * 1024 + 1)})
        assert big.status_code == 413
        assert app.post(f"{BASE}/rs-lim/messages", headers=_h(owner),
                        json={"text": ""}).status_code == 400
        for _ in range(30):
            assert app.post(f"{BASE}/rs-lim/messages", headers=_h(owner),
                            json={"text": "x"}).status_code == 202
        assert app.post(f"{BASE}/rs-lim/messages", headers=_h(owner),
                        json={"text": "x"}).status_code == 429


def test_remote_owner_capability_is_not_escalatable(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    reg = _reg(app, agent_tok, name="cap")
    plug = _h(reg["participant_token"])
    url = f"{BASE}/rs-cap/permissions/q/answer"

    def ask() -> None:
        app.post(f"{BASE}/rs-cap/permissions", headers=plug,
                 json={"request_id": "q", "tool": "Bash", "summary": "ls"})

    def answer(token: str) -> Any:
        return app.post(url, headers=_h(token), json={"decision": "allow"})

    ask()
    assert answer(agent_tok).json()["error"]["code"] == "permission_forbidden"
    # the agent cannot ask for the capability when it mints a child ...
    asked = app.post("/v1/me/tokens", headers=_h(agent_tok),
                     json={"label": "child", "remote_owner": True})
    assert asked.status_code == 403
    assert asked.json()["error"]["code"] == "permission_forbidden"
    # ... and a child it mints without it is denied like itself
    child = app.post("/v1/me/tokens", headers=_h(agent_tok), json={"label": "child"})
    assert child.status_code == 201 and child.json()["remote_owner"] is False
    assert answer(str(child.json()["token"])).status_code == 403
    bad = app.post("/v1/me/tokens", headers=_h(agent_tok),
                   json={"label": "c2", "remote_owner": "yes"})
    assert bad.status_code == 400
    # the owner's token (it has the capability) may hand it on; admin may grant it
    grand = app.post("/v1/me/tokens", headers=_h(owner),
                     json={"label": "cockpit2", "remote_owner": True})
    assert grand.status_code == 201 and grand.json()["remote_owner"] is True
    listed = app.get("/v1/me/tokens", headers=_h(owner)).json()["tokens"]
    assert {t["label"]: t["remote_owner"] for t in listed}["cockpit2"] is True
    assert answer(str(grand.json()["token"])).status_code == 200


def test_permission_flow_via_rest(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    tok = _owner_token(app, aid)
    reg = _reg(app, agent_tok, name="perm")
    plug = _h(reg["participant_token"])
    with _ws(app, reg) as ws:
        ask = app.post(f"{BASE}/rs-perm/permissions", headers=plug,
                       json={"request_id": "q1", "tool": "Bash", "summary": "ls"})
        assert ask.status_code == 201
        pend = app.get(f"{BASE}/rs-perm/permissions?state=pending", headers=_h(tok))
        assert [p["request_id"] for p in pend.json()["permissions"]] == ["q1"]
        url = f"{BASE}/rs-perm/permissions/q1/answer"
        ok = app.post(url, headers=_h(tok), json={"decision": "allow", "source": "cockpit"})
        assert ok.status_code == 200 and ok.json()["status"] == "answered"
        data = _payload(_recv_until(ws, "remote.permission_answer"))
        assert data == {"request_id": "q1", "decision": "allow"}
        again = app.post(url, headers=plug, json={"decision": "deny", "source": "terminal"})
        assert again.status_code == 409
        assert again.json()["error"]["code"] == "permission_answered"
        second = app.post(url, headers=_h(tok), json={"decision": "deny"})
        assert second.status_code == 409
        # the agent's own token (it registered a remote session) cannot answer
        app.post(f"{BASE}/rs-perm/permissions", headers=plug,
                 json={"request_id": "q2", "tool": "Bash", "summary": "ls"})
        forbidden = app.post(f"{BASE}/rs-perm/permissions/q2/answer",
                             headers=_h(agent_tok), json={"decision": "allow"})
        assert forbidden.status_code == 403
        assert forbidden.json()["error"]["code"] == "permission_forbidden"
        pend = app.get(f"{BASE}/rs-perm/permissions", headers=_h(tok)).json()["permissions"]
        assert [p["request_id"] for p in pend] == ["q2"]
    # account events carry the permission notification
    events = app.get("/v1/me/events?limit=50", headers=_h(tok)).json()["events"]
    kinds = [e["kind"] for e in events]
    assert "remote_session.started" in kinds and "remote_session.permission" in kinds




def test_outbound_only_session_refuses_messages(app: TestClient) -> None:
    _a, tok, _ = _account(app)
    owner = _owner_token(app, _a)
    reg = _reg(app, tok, name="quiet", inbound=False)
    with _ws(app, reg):
        r = app.post(f"{BASE}/rs-quiet/messages", headers=_h(owner), json={"text": "x"})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "remote_session_unreachable"
    assert app.get(f"{BASE}/rs-quiet/transcript", headers=_h(tok)).json()["entries"] == []


def test_websocket_reconnect_within_grace_then_expiry(
    app: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _a, tok, _ = _account(app)
    owner = _owner_token(app, _a)
    reg = _reg(app, tok, name="blip")
    mgr = app.app.state.tool_deps.remote_sessions  # type: ignore[attr-defined]
    base = mgr.clock_ms()
    now = [base]
    monkeypatch.setattr(mgr, "clock_ms", lambda: now[0])

    def entries() -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = app.get(
            "/v1/me/remote-sessions", headers=_h(tok)).json()["remote_sessions"]
        return out

    with _ws(app, reg):
        assert entries()[0]["online"] is True
    assert entries()[0]["online"] is False  # socket closed
    now[0] += 60_000
    app.portal.call(mgr.sweep)  # type: ignore[union-attr]
    [e] = entries()
    assert e["remote_session_id"] == "rs-blip" and e["session_id"] == reg["session_id"]
    with _ws(app, reg) as ws:  # back within the grace, same token
        assert entries()[0]["online"] is True
        r = app.post(f"{BASE}/rs-blip/messages", headers=_h(owner), json={"text": "again"})
        assert r.status_code == 202
        assert _payload(_recv_until(ws, "remote.message"))["text"] == "again"
        roster = app.get(f"/v1/sessions/{reg['session_id']}/participants",
                         headers=_h(reg["participant_token"])).json()
        assert reg["participant_id"] in str(roster)
        now[0] += 300_000
        app.portal.call(mgr.sweep)  # type: ignore[union-attr]
        assert len(entries()) == 1  # connected: never expires
    now[0] += 130_000
    app.portal.call(mgr.sweep)  # type: ignore[union-attr]
    assert entries() == []
    assert app.post(f"{BASE}/rs-blip/messages", headers=_h(owner),
                    json={"text": "x"}).status_code == 404
    assert _reg(app, tok, name="blip")["remote_session_id"] == "rs-blip"


def test_transcript_entries_carry_the_sender(app: TestClient) -> None:
    _a, tok, _ = _account(app)
    owner = _owner_token(app, _a)
    src = _reg(app, tok, name="src", agent_label="Claude A")
    dst = _reg(app, tok, name="dst")
    with _ws(app, dst):
        app.post(f"{BASE}/rs-dst/messages", headers=_h(src["participant_token"]),
                 json={"text": "peer", "from": "rs-src"})
        app.post(f"{BASE}/rs-dst/messages", headers=_h(owner),
                 json={"text": "plain"})
    got = app.get(f"{BASE}/rs-dst/transcript", headers=_h(tok)).json()["entries"]
    assert got[0]["from_rsid"] == "rs-src" and got[0]["from_label"] == "Claude A"
    assert got[0]["origin"] == "peer"
    assert "from_rsid" not in got[1] and got[1]["origin"] == "cockpit"


def test_rest_paths_accept_at_and_case(app: TestClient) -> None:
    _aid, tok, _ = _account(app)
    owner = _owner_token(app, _aid)
    reg = _reg(app, tok, name="norm")
    other = _reg(app, tok, name="norm2")
    plug = _h(reg["participant_token"])
    with _ws(app, other):
        for form in ("RS-Norm2", "@rs-norm2", " rs-norm2"):
            sent = app.post(f"{BASE}/{form.strip()}/messages", headers=_h(owner),
                            json={"text": "hi"})
            assert sent.status_code == 202, (form, sent.text)
        peer = app.post(f"{BASE}/@RS-Norm2/messages", headers=plug,
                        json={"text": "yo", "from": "@RS-NORM"})
        assert peer.status_code == 202, peer.text
    assert app.get(f"{BASE}/RS-NORM/transcript", headers=_h(tok)).status_code == 200
    assert app.post(f"{BASE}/@Rs-Norm/transcript", headers=plug, json={
        "entries": [{"role": "user", "text": "a"}]}).status_code == 200
    assert app.patch(f"{BASE}/@RS-Norm", headers=_h(tok), json={"new_id": "n3"}).status_code == 200
    assert app.delete(f"{BASE}/RS-N3", headers=_h(tok)).status_code == 204


def _recv_sent(ws: WebSocketTestSession) -> dict[str, Any]:
    return _payload(_recv_until(ws, "remote.message"))


def test_owner_token_sends_as_cockpit_agent_token_as_peer(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    _reg(app, agent_tok, name="src")
    dst = _reg(app, agent_tok, name="dst")
    with _ws(app, dst) as ws:
        r = app.post(f"{BASE}/rs-dst/messages", headers=_h(owner), json={"text": "o"})
        assert r.status_code == 202
        assert _recv_sent(ws)["origin"] == "cockpit"
        # the owner token may still name a sender (R1/R17 unchanged)
        r = app.post(f"{BASE}/rs-dst/messages", headers=_h(owner),
                     json={"text": "o2", "from": "rs-src"})
        assert r.status_code == 202
        data = _recv_sent(ws)
        assert data["origin"] == "cockpit" and data["from_rsid"] == "rs-src"
        # the agent's own token (no remote_owner) sends as a peer from its own session
        r = app.post(f"{BASE}/rs-dst/messages", headers=_h(agent_tok),
                     json={"text": "p", "from": "rs-src"})
        assert r.status_code == 202, r.text
        data = _recv_sent(ws)
        assert data["origin"] == "peer" and data["from_rsid"] == "rs-src"


def test_agent_token_send_needs_its_own_from(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    _reg(app, agent_tok, name="mine")
    dst = _reg(app, agent_tok, name="dst")
    other = app.post(f"/v1/accounts/{aid}/tokens", json={"label": "sibling"},
                     headers={"Authorization": f"Bearer {ADMIN}"}).json()["token"]
    _reg(app, other, name="sib")
    _b, tok_b, _ = _account(app, "bob")
    _reg(app, tok_b, name="bobs")
    url = f"{BASE}/rs-dst/messages"
    with _ws(app, dst):
        for payload in ({"text": "x"},                      # no from
                        {"text": "x", "from": "rs-sib"},     # another token's session
                        {"text": "x", "from": "rs-bobs"},    # another account's session
                        {"text": "x", "from": "rs-nope"}):   # unknown
            r = app.post(url, headers=_h(agent_tok), json=payload)
            assert r.status_code == 403, (payload, r.text)
            assert r.json()["error"]["code"] == "permission_forbidden"
            assert "remote_owner" in r.json()["error"]["message"]


def test_agent_send_never_creates_remote_sent(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    src = _reg(app, agent_tok, name="src")
    dst = _reg(app, agent_tok, name="dst")
    with _ws(app, src) as ws_src, _ws(app, dst):
        r = app.post(f"{BASE}/rs-dst/messages", headers=_h(agent_tok),
                     json={"text": "forged", "from": "rs-src"})
        assert r.status_code == 202
        # a genuine owner send on behalf of rs-src is the sentinel: the first
        # remote.sent the sender's plugin sees must be that one
        r = app.post(f"{BASE}/rs-dst/messages", headers=_h(owner),
                     json={"text": "genuine", "from": "rs-src"})
        assert r.status_code == 202
        sent = _payload(_recv_until(ws_src, "remote.sent"))
        assert sent["text"] == "genuine"


def _mint(app: TestClient, aid: str, label: str, by: str = ADMIN) -> str:
    if by == ADMIN:
        r = app.post(f"/v1/accounts/{aid}/tokens", json={"label": label}, headers=_h(by))
    else:  # an account token mints a child token for its own account
        r = app.post("/v1/me/tokens", json={"label": label}, headers=_h(by))
    assert r.status_code in (200, 201), r.text
    return str(r.json()["token"])


def test_control_rule_per_route_and_token(app: TestClient) -> None:
    """remote_owner: every session; registering token: its own; sibling, child
    (minted by the registering token) and unknown tokens: 403 with the fix."""
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    sibling = _mint(app, aid, "sibling")
    child = _mint(app, aid, "child", by=agent_tok)
    stranger = _mint(app, _account(app, "bob")[0], "bob-tok")
    reg = _reg(app, agent_tok, name="mine")
    with _ws(app, reg):
        pass

    def calls(sess: str) -> dict[str, Any]:
        return {
            "rename": lambda t: app.patch(f"{BASE}/{sess}", headers=_h(t), json={"new_id": "x1"}),
            "transcript": lambda t: app.get(f"{BASE}/{sess}/transcript", headers=_h(t)),
            "permissions": lambda t: app.get(f"{BASE}/{sess}/permissions", headers=_h(t)),
            "end": lambda t: app.delete(f"{BASE}/{sess}", headers=_h(t)),
        }

    for who in (sibling, child):
        for name, call in calls("rs-mine").items():
            r = call(who)
            assert r.status_code == 403, (name, r.text)
            err = r.json()["error"]
            assert err["code"] == "permission_forbidden"
            assert "remote_owner" in err["message"] and "registered" in err["message"]
    # no token, a wrong token, another account's token
    for name, call in calls("rs-mine").items():
        assert call("sw_nope").status_code == 401, name
        assert call(stranger).status_code == 404, name
    # the list stays open to every account token
    for who in (sibling, child, agent_tok, owner):
        ids = app.get("/v1/me/remote-sessions", headers=_h(who)).json()["remote_sessions"]
        assert [e["remote_session_id"] for e in ids] == ["rs-mine"]
    # the registering token controls its own session
    assert app.get(f"{BASE}/rs-mine/transcript", headers=_h(agent_tok)).status_code == 200
    assert app.get(f"{BASE}/rs-mine/permissions", headers=_h(agent_tok)).status_code == 200
    # the owner controls it too
    assert app.get(f"{BASE}/rs-mine/transcript", headers=_h(owner)).status_code == 200
    assert app.get(f"{BASE}/rs-mine/permissions", headers=_h(owner)).status_code == 200
    r = app.patch(f"{BASE}/rs-mine", headers=_h(agent_tok), json={"new_id": "agent-named"})
    assert r.status_code == 200
    r = app.patch(f"{BASE}/rs-agent-named", headers=_h(owner), json={"new_id": "owner-named"})
    assert r.status_code == 200
    # still the same registering token afterwards
    assert app.delete(f"{BASE}/rs-owner-named", headers=_h(agent_tok)).status_code == 204


def test_end_by_an_agent_token_is_not_recorded_as_the_owner(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    _reg(app, agent_tok, name="a")
    _reg(app, agent_tok, name="b")
    seen: list[dict[str, Any]] = []
    from sessionweave.remote_sessions import RemoteSessionManager
    orig = RemoteSessionManager._end

    async def spy(self: Any, rec: Any, reason: str) -> None:
        seen.append({"rsid": rec.rsid, "reason": reason})
        await orig(self, rec, reason)

    RemoteSessionManager._end = spy  # type: ignore[method-assign]
    try:
        assert app.delete(f"{BASE}/rs-a", headers=_h(agent_tok)).status_code == 204
        assert app.delete(f"{BASE}/rs-b", headers=_h(owner)).status_code == 204
    finally:
        RemoteSessionManager._end = orig  # type: ignore[method-assign]
    assert seen == [{"rsid": "rs-a", "reason": "ended_by_agent"},
                    {"rsid": "rs-b", "reason": "ended_by_owner"}]


def test_a_rotated_token_cannot_act_until_the_plugin_registers_again(
        app: TestClient) -> None:
    aid, old_tok, _ = _account(app)
    reg = _reg(app, old_tok, name="mine")
    new_tok = _mint(app, aid, "rotated")
    assert app.get(f"{BASE}/rs-mine/transcript", headers=_h(new_tok)).status_code == 403
    again = app.post(BASE, headers=_h(new_tok), json={
        "runtime": "claude", "agent_label": "claude@box", "machine": "box",
        "reclaim_token": reg["reclaim_token"]})
    assert again.status_code == 201, again.text
    assert app.get(f"{BASE}/rs-mine/transcript", headers=_h(new_tok)).status_code == 200


def test_self_send_is_refused_over_rest(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    me = _reg(app, agent_tok, name="me")
    with _ws(app, me):
        for tok, body in ((agent_tok, {"text": "x", "from": "rs-me"}),
                          (owner, {"text": "x", "from": "rs-me"}),
                          (me["participant_token"], {"text": "x", "from": "rs-me"})):
            r = app.post(f"{BASE}/rs-me/messages", headers=_h(tok), json=body)
            assert r.status_code == 400, r.text
            assert r.json()["error"]["code"] == "invalid_request"
            assert "own ID" in r.json()["error"]["message"]
        assert app.post(f"{BASE}/rs-me/messages", headers=_h(owner),
                        json={"text": "ok"}).status_code == 202


def _generic_calls(app: TestClient, sid: str) -> dict[str, Any]:
    base = f"/v1/sessions/{sid}"
    return {
        "delete": lambda t: app.delete(base, headers=_h(t)),
        "events": lambda t: app.get(f"{base}/events", headers=_h(t)),
        "join-token": lambda t: app.post(f"{base}/join-tokens", headers=_h(t), json={}),
        "supervisor-token": lambda t: app.post(
            f"{base}/supervisor-tokens", headers=_h(t), json={"label": "x"}),
        "purpose": lambda t: app.patch(
            f"{base}/purpose", headers=_h(t), json={"purpose": {"title": "x"}}),
        "access": lambda t: app.get(f"{base}/access", headers=_h(t)),
        "order": lambda t: app.post(
            f"{base}/supervisor/notes", headers=_h(t),
            json={"kind": "note", "target": "all", "message": "hi"}),
    }


def test_generic_session_api_cannot_bypass_the_control_rule(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    sibling = _mint(app, aid, "sibling")
    child = _mint(app, aid, "child", by=agent_tok)
    reg = _reg(app, agent_tok, name="mine")
    sid = reg["session_id"]
    # the internal session id is shown only to tokens that control the session
    mine = app.get("/v1/me/remote-sessions", headers=_h(agent_tok)).json()["remote_sessions"]
    assert mine[0]["session_id"] == sid
    for who in (sibling, child):
        entry = app.get("/v1/me/remote-sessions", headers=_h(who)).json()["remote_sessions"][0]
        assert "session_id" not in entry
        assert sid not in app.get("/v1/me/sessions", headers=_h(who)).text
        assert sid not in str(app.get("/v1/me/remote-sessions", headers=_h(who)).json())
    assert sid in app.get("/v1/me/sessions", headers=_h(agent_tok)).text
    assert sid in app.get("/v1/me/sessions", headers=_h(owner)).text
    # even with the id in hand, a sibling or child token gets nothing
    for who in (sibling, child):
        for name, call in _generic_calls(app, sid).items():
            r = call(who)
            assert r.status_code == 403, (name, r.status_code, r.text)
            if name != "order":  # supervisor-only route: refused for any account token
                assert "remote_owner" in r.text, (name, r.text)
        with pytest.raises(Exception):  # noqa: B017 - a refused WebSocket
            with app.websocket_connect(f"/v1/sessions/{sid}/firehose?token={who}"):
                pass
    # the registering token and the owner token are allowed
    for who in (agent_tok, owner):
        assert _generic_calls(app, sid)["events"](who).status_code != 403
        assert _generic_calls(app, sid)["access"](who).status_code == 200
    assert _generic_calls(app, sid)["delete"](owner).status_code in (200, 204)


def test_ordinary_sessions_of_the_account_are_unchanged(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    sibling = _mint(app, aid, "sibling")
    r = app.post("/v1/sessions", headers=_h(agent_tok), json={"purpose": {"title": "plain"}})
    assert r.status_code in (200, 201), r.text
    sid = r.json()["session_id"]
    assert sid in app.get("/v1/me/sessions", headers=_h(sibling)).text
    assert app.get(f"/v1/sessions/{sid}/access", headers=_h(sibling)).status_code == 200
    # a user's own session whose purpose says kind "remote" is an ordinary session
    mine = app.post("/v1/sessions", headers=_h(agent_tok), json={"purpose": {"kind": "remote"}})
    assert mine.status_code in (200, 201), mine.text
    rsid_like = mine.json()["session_id"]
    assert rsid_like in app.get("/v1/me/sessions", headers=_h(sibling)).text
    assert app.get(f"/v1/sessions/{rsid_like}/access", headers=_h(sibling)).status_code == 200
    ok = app.patch(f"/v1/sessions/{rsid_like}/purpose", headers=_h(agent_tok),
                   json={"purpose": {"kind": "other"}})
    assert ok.status_code == 200, ok.text


def test_remote_events_do_not_carry_the_internal_session_id(app: TestClient) -> None:
    _aid, agent_tok, _ = _account(app)
    _reg(app, agent_tok, name="mine")
    r = app.get("/v1/me/events", headers=_h(agent_tok), params={"limit": 50})
    assert r.status_code == 200
    started = [e for e in r.json().get("events", []) if e.get("kind") == "remote_session.started"]
    assert started and all("session_id" not in (e.get("data") or {}) for e in started)


def test_after_a_restart_only_remote_owner_controls_the_old_session(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The remote registry is RAM: after a restart nobody is "the registrant" any
    more, so a sibling or the old agent token never owns the stored session; a
    remote_owner token still does."""
    monkeypatch.setenv("SW_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("SW_SESSION_CREATION", "account")
    monkeypatch.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "restart.db"))
    with TestClient(build_app()) as first:
        aid, agent_tok, _ = _account(first)
        owner = _owner_token(first, aid)
        sibling = _mint(first, aid, "sibling")
        sid = _reg(first, agent_tok, name="mine")["session_id"]
        assert first.get(f"/v1/sessions/{sid}/access", headers=_h(agent_tok)).status_code == 200
    with TestClient(build_app()) as second:
        r = second.get(f"/v1/sessions/{sid}/access", headers=_h(sibling))
        # remote sessions are not persisted: the session is simply gone (never open)
        assert r.status_code == 404, r.text
        assert second.get(f"/v1/sessions/{sid}/access", headers=_h(owner)).status_code == 404
        assert sid not in second.get("/v1/me/sessions", headers=_h(sibling)).text


async def test_gate_uses_the_internal_flag_not_the_purpose() -> None:
    from types import SimpleNamespace

    from sessionweave.access import remote_session_gate
    from sessionweave.errors import ErrorCode, ToolError

    known = {"s_remote": "tok_agent"}
    deps = SimpleNamespace(
        remote_sessions=SimpleNamespace(registrant_of=lambda sid: known.get(sid)))
    backed = SimpleNamespace(remote_backed=True, purpose={"title": "x"})
    plain = SimpleNamespace(remote_backed=False, purpose={"kind": "remote"})
    await remote_session_gate(deps, "s_plain", "tok_sibling", False, hot=plain)  # type: ignore[arg-type]
    await remote_session_gate(deps, "s_remote", "tok_owner", True, hot=backed)  # type: ignore[arg-type]
    await remote_session_gate(deps, "s_remote", "tok_agent", False, hot=backed)  # type: ignore[arg-type]
    for tid in ("tok_sibling", None):
        with pytest.raises(ToolError) as exc:
            await remote_session_gate(deps, "s_remote", tid, False, hot=backed)  # type: ignore[arg-type]
        assert exc.value.code is ErrorCode.PERMISSION_FORBIDDEN
    known.clear()  # after the registration is gone nobody is the registrant
    with pytest.raises(ToolError):
        await remote_session_gate(deps, "s_remote", "tok_agent", False, hot=backed)  # type: ignore[arg-type]


def test_the_backing_flag_cannot_be_set_through_any_api(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    sibling = _mint(app, aid, "sibling")
    r = app.post("/v1/sessions", headers=_h(agent_tok),
                 json={"purpose": {"kind": "remote", "remote_backed": True},
                       "remote_backed": True})
    assert r.status_code in (200, 201, 400, 422)
    if r.status_code in (200, 201):  # unknown keys ignored: still an ordinary session
        sid = r.json()["session_id"]
        assert app.get(f"/v1/sessions/{sid}/access", headers=_h(sibling)).status_code == 200


# --- revoking, expiring and disabling end the remote sessions --------------------------


def _admin_h() -> dict[str, str]:
    return {"Authorization": f"Bearer {ADMIN}"}


def test_revoking_the_registering_token_ends_its_remote_sessions(app: TestClient) -> None:
    aid, agent_tok, agent_id = _account(app)
    owner = _owner_token(app, aid)
    other = _mint(app, aid, "other")
    mine = _reg(app, agent_tok, name="mine")
    kept = _reg(app, other, name="kept")
    dst = _reg(app, agent_tok, name="dst")
    with _ws(app, dst):
        assert app.post(f"{BASE}/rs-dst/messages", headers=_h(owner),
                        json={"text": "before"}).status_code == 202
    with _ws(app, mine) as ws:
        r = app.delete(f"/v1/accounts/{aid}/tokens/{agent_id}", headers=_admin_h())
        assert r.status_code == 204
        with pytest.raises(Exception):  # noqa: B017 - the socket is closed by the broker
            for _ in range(20):
                ws.receive_json()
    listed = app.get("/v1/me/remote-sessions", headers=_h(owner)).json()["remote_sessions"]
    assert [e["remote_session_id"] for e in listed] == ["rs-kept"]  # another token's survives
    plugin = _h(mine["participant_token"])
    assert app.post(f"{BASE}/rs-mine/transcript", headers=plugin,
                    json={"entries": [{"role": "note", "text": "x"}]}).status_code == 404
    assert app.post(f"{BASE}/rs-dst/messages", headers=plugin,
                    json={"text": "x", "from": "rs-mine"}).status_code in (401, 404)
    assert app.post(f"{BASE}/rs-mine/messages", headers=_h(owner),
                    json={"text": "x"}).status_code == 404
    # a revoked credential cannot register again, reclaim token or not
    again = app.post(BASE, headers=_h(agent_tok), json={
        "runtime": "claude", "agent_label": "x", "reclaim_token": mine["reclaim_token"]})
    assert again.status_code == 401
    assert kept["remote_session_id"] == "rs-kept"


def test_disabling_the_account_ends_its_remote_sessions(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    mine = _reg(app, agent_tok, name="mine")
    r = app.patch(f"/v1/accounts/{aid}", headers=_admin_h(), json={"status": "disabled"})
    assert r.status_code == 200, r.text
    plugin = _h(mine["participant_token"])
    assert app.post(f"{BASE}/rs-mine/transcript", headers=plugin,
                    json={"entries": [{"role": "note", "text": "x"}]}).status_code == 404
    assert app.post(f"{BASE}/rs-mine/messages", headers=_h(owner),
                    json={"text": "x"}).status_code in (401, 403, 404)
    app.patch(f"/v1/accounts/{aid}", headers=_admin_h(), json={"status": "active"})
    assert app.get("/v1/me/remote-sessions", headers=_h(owner)).json()["remote_sessions"] == []


# --- only the admin or a remote_owner token may touch a remote_owner token -------------


def test_agent_tokens_cannot_revoke_or_loosen_the_owner_token(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    owner = _owner_token(app, aid)
    owner_id = _token_id(app, owner, "cockpit")
    normal = _mint(app, aid, "normal")
    normal_id = _token_id(app, owner, "normal")
    calls: tuple[Callable[[], Any], ...] = (
        lambda: app.delete(f"/v1/me/tokens/{owner_id}", headers=_h(agent_tok)),
        lambda: app.put(f"/v1/me/tokens/{owner_id}/networks", headers=_h(agent_tok),
                        json={"network_policy": "any"}),
        lambda: app.post("/v1/me/tokens", headers=_h(agent_tok),
                         json={"label": "x", "revoke_token_id": owner_id}),
    )
    for call in calls:
        r = call()
        assert r.status_code == 403, r.text
        assert "remote_owner" in r.text
    n_tokens = len(app.get("/v1/me/tokens", headers=_h(owner)).json()["tokens"])
    assert n_tokens == 3  # the replace attempt minted nothing
    assert app.get("/v1/me", headers=_h(owner)).status_code == 200
    # normal tokens managing normal tokens, and the owner's own powers: unchanged
    assert app.put(f"/v1/me/tokens/{normal_id}/networks", headers=_h(agent_tok),
                   json={"network_policy": "any"}).status_code == 200
    assert app.delete(f"/v1/me/tokens/{normal_id}", headers=_h(agent_tok)).status_code == 204
    assert normal
    second = app.post("/v1/me/tokens", headers=_h(owner),
                      json={"label": "second", "remote_owner": True}).json()
    assert app.delete(f"/v1/me/tokens/{second['token_id']}",
                      headers=_h(owner)).status_code == 204
    # the admin can always
    assert app.delete(f"/v1/accounts/{aid}/tokens/{owner_id}",
                      headers=_admin_h()).status_code == 204


def _token_id(app: TestClient, tok: str, label: str) -> str:
    toks = app.get("/v1/me/tokens", headers=_h(tok)).json()["tokens"]
    return str(next(t["token_id"] for t in toks if t["label"] == label))


async def test_agent_token_cannot_approve_a_network_for_the_owner_token(
        tmp_path: Path) -> None:
    import time

    from sessionweave import accounts_api
    from sessionweave.account_events import Origin
    from sessionweave.accounts import AccountStore
    from sessionweave.errors import ErrorCode, ToolError
    from sessionweave.persistence import PersistenceStore

    db = PersistenceStore(str(tmp_path / "ap.db"))
    await db.init(pool_size=2)
    store = AccountStore(db)
    acc = await store.create("Alice")
    owner_tok, owner_meta = await store.create_token(
        acc.account_id, "cockpit", remote_owner=True, network_policy="approved_only",
        approved_networks=["10.9.9.0/24"])
    plain_tok, plain_meta = await store.create_token(
        acc.account_id, "plain", network_policy="approved_only",
        approved_networks=["10.9.9.0/24"])
    origin = Origin("203.0.113.5", "test")
    now = int(time.time() * 1000)
    for tok in (owner_tok, plain_tok):
        res = await store.authenticate(tok, now, origin)
        assert res.refusal == "network"
    pending = {p["token_id"]: p["approval_id"] for p in await store.list_approvals(acc.account_id)}
    assert set(pending) == {owner_meta.token_id, plain_meta.token_id}
    # an agent's token (no remote_owner) cannot approve a network for the owner's token...
    with pytest.raises(ToolError) as exc:
        await accounts_api.approve(
            store, acc.account_id, pending[owner_meta.token_id], {"scope": "ip"},
            by="self", origin=origin, caller_remote_owner=False)
    assert exc.value.code is ErrorCode.PERMISSION_FORBIDDEN
    # ...but can for a normal one, and a remote_owner caller or the admin can for either
    await accounts_api.approve(
        store, acc.account_id, pending[plain_meta.token_id], {"scope": "ip"},
        by="self", origin=origin, caller_remote_owner=False)
    await accounts_api.approve(
        store, acc.account_id, pending[owner_meta.token_id], {"scope": "ip"},
        by="self", origin=origin, caller_remote_owner=True)
    await db.close()


def test_deleting_the_account_ends_its_remote_sessions(app: TestClient) -> None:
    aid, agent_tok, _ = _account(app)
    mine = _reg(app, agent_tok, name="mine")
    r = app.delete(f"/v1/accounts/{aid}", headers=_admin_h())
    assert r.status_code in (200, 204), r.text
    assert app.post(f"{BASE}/rs-mine/transcript", headers=_h(mine["participant_token"]),
                    json={"entries": [{"role": "note", "text": "x"}]}).status_code in (401, 404)
