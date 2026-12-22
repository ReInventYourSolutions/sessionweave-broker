"""ApprovalManager in-process: requests, waits, decisions, modes, expiry,
cancellation, redaction, account events and the launch's approval source."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import pytest

from sessionweave.access import Principal
from sessionweave.approvals import (
    KEEP_FINAL_MS,
    RATE_MAX_REQUESTS,
    RATE_WINDOW_MS,
    ApprovalActor,
    ApprovalManager,
    actor_from_principal,
    redact_secrets,
)
from sessionweave.config import approval_settings
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.launches import Launch
from sessionweave.session import Session
from sessionweave.tools import ToolDeps
from tests.unit.test_launches import KEY, _deps, _join, _register, _session

OWNER = "acc_owner"
OPERATOR = ApprovalActor("operator", OWNER)
SUPERVISOR = ApprovalActor("supervisor")


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000_000

    def __call__(self) -> int:
        return self.now


@dataclass
class _World:
    deps: ToolDeps
    mgr: ApprovalManager
    sess: Session
    lch: Launch
    agent: Principal
    clock: _Clock
    events: list[tuple[str, str, dict[str, Any]]]
    sid: str


async def _world(
    *, mode: str = "by_type", types: tuple[str, ...] = ("network", "Database access"),
    owner: str | None = OWNER, env: dict[str, str] | None = None,
) -> _World:
    deps = _deps()
    events: list[tuple[str, str, dict[str, Any]]] = []

    async def emit(account_id: str, kind: str, data: dict[str, Any]) -> None:
        events.append((account_id, kind, data))

    clock = _Clock()
    mgr = ApprovalManager(deps.launches, emit, approval_settings(env or {}), clock)
    deps.approvals = mgr
    _lid, conn = _register(deps, None, KEY, "worker")
    made = await _session(deps)
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    out = await deps.launches.launch(
        sess, Principal("creator"), {"task": "t", "launcher_key": KEY, "profile_id": "worker"},
        broker_url=None, owner_name=None)
    order = conn.frames("launch")[-1]
    joined = await _join(deps, made["session_id"], order["join_credential"])
    lch = deps.launches.get(out["launch_id"])
    assert lch is not None and lch.status == "joined"
    lch.approval_definition_mode, lch.approval_types = mode, types
    # The owner account (for the account events), set after the launch: the
    # fake launcher is an open-mode one.
    sess.auth._owner_account_id = owner
    return _World(deps, mgr, sess, lch, Principal("participant", joined["participant_id"]),
                  clock, events, made["session_id"])


async def _ask(w: _World, type: str = "network", description: str = "curl example.org",
               principal: Principal | None = None) -> dict[str, Any]:
    return await w.mgr.request(w.sess, principal or w.agent, type=type,
                               description=description)


def _code(exc: pytest.ExceptionInfo[ToolError]) -> ErrorCode:
    return exc.value.code


async def test_request_pending_then_approved_wakes_the_waiter() -> None:
    w = await _world()
    req = await _ask(w, type="NETWORK")
    assert req["status"] == "pending" and req["type_listed"] is True
    assert req["request_id"].startswith("agr_") and len(req["request_id"]) == 20
    assert req["launch_id"] == w.lch.launch_id and req["profile_id"] == "worker"
    assert req["machine"] == "box" and req["participant_id"] == w.agent.participant_id
    assert req["expires_at_ms"] == w.clock.now + 1800 * 1000
    assert req["decided_by"] is None and req["decided_at_ms"] is None
    waiter = asyncio.create_task(w.mgr.wait(w.sess, w.agent, req["request_id"], 10))
    await asyncio.sleep(0)
    assert not waiter.done()
    out = await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "approve", "ok go")
    assert out["status"] == "approved" and out["reason"] == "ok go"
    assert out["decided_by"] == {"role": "operator", "account_id": OWNER}
    got = await asyncio.wait_for(waiter, 1)
    assert got["status"] == "approved"


async def test_deny_by_supervisor_and_unlisted_type() -> None:
    w = await _world()
    req = await _ask(w, type="shell commands")
    assert req["type_listed"] is False and req["status"] == "pending"
    out = await w.mgr.decide(w.sess, SUPERVISOR, req["request_id"], "deny", None)
    assert out["status"] == "denied"
    assert out["decided_by"] == {"role": "supervisor", "account_id": None}
    assert (await w.mgr.wait(w.sess, w.agent, req["request_id"], 0))["status"] == "denied"


async def test_expiry_with_short_timeout() -> None:
    w = await _world(env={"SW_APPROVAL_TIMEOUT_S": "5"})
    req = await _ask(w)
    assert req["expires_at_ms"] == w.clock.now + 5000
    stored = w.mgr.get(req["request_id"])
    assert stored is not None and stored.timer is not None
    loop = asyncio.get_running_loop()
    assert 4 < stored.timer.when() - loop.time() <= 5
    waiter = asyncio.create_task(w.mgr.wait(w.sess, w.agent, req["request_id"], 10))
    await asyncio.sleep(0)
    w.clock.now += 5000
    w.mgr._expire(req["request_id"])  # what the timer calls
    got = await asyncio.wait_for(waiter, 1)
    assert got["status"] == "expired" and got["decided_by"] is None
    assert got["decided_at_ms"] == w.clock.now
    with pytest.raises(ToolError) as exc:
        await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "approve", None)
    assert _code(exc) is ErrorCode.APPROVAL_DECIDED
    assert w.mgr.get(req["request_id"]).status == "expired"  # type: ignore[union-attr]


async def test_timer_really_expires() -> None:
    w = await _world(env={"SW_APPROVAL_TIMEOUT_S": "5"})
    req = await _ask(w)
    stored = w.mgr.get(req["request_id"])
    assert stored is not None and stored.timer is not None
    stored.timer.cancel()
    stored.timer = asyncio.get_running_loop().call_later(0.01, w.mgr._expire,
                                                         req["request_id"])
    got = await w.mgr.wait(w.sess, w.agent, req["request_id"], 2)
    assert got["status"] == "expired"


async def test_auto_mode_approves_at_once() -> None:
    w = await _world(mode="auto", types=())
    req = await _ask(w)
    assert req["status"] == "approved"
    assert req["decided_by"] == {"role": "mode", "account_id": None}
    assert w.mgr.get(req["request_id"]).timer is None  # type: ignore[union-attr]
    # the answer is the record: no persisted account event per auto approval
    assert w.events == []


@pytest.mark.parametrize("mode", ["auto", "always"])
async def test_request_rate_limit_per_launch(mode: str) -> None:
    w = await _world(mode=mode, types=())
    w.mgr.settings = approval_settings({"SW_APPROVAL_PENDING_MAX": "50"})
    for i in range(RATE_MAX_REQUESTS):
        if mode == "always" and i and i % 50 == 0:
            # keep under the pending limit: decide the pending ones
            for r in w.mgr.list(w.sess)["requests"]:
                await w.mgr.decide(w.sess, OPERATOR, r["request_id"], "deny", None)
        await _ask(w)
    with pytest.raises(ToolError) as exc:
        await _ask(w)
    assert _code(exc) is ErrorCode.APPROVAL_PENDING_LIMIT
    assert "per agent per 60 s" in exc.value.message
    w.clock.now += RATE_WINDOW_MS  # the window rolls on
    assert (await _ask(w))["status"] in ("approved", "pending")


async def test_switch_to_auto_approves_pending_and_back() -> None:
    w = await _world()
    first, second = await _ask(w), await _ask(w, type="database access")
    entry = await w.mgr.set_mode(w.sess, OPERATOR, w.lch.launch_id, "auto")
    assert entry == {"launch_id": w.lch.launch_id, "participant_id": w.agent.participant_id,
                     "profile_id": "worker", "machine": "box", "definition_mode": "by_type",
                     "types": ["network", "Database access"], "mode": "auto"}
    for rid in (first["request_id"], second["request_id"]):
        got = await w.mgr.wait(w.sess, w.agent, rid, 0)
        assert got["status"] == "approved"
        assert got["decided_by"] == {"role": "mode", "account_id": OWNER}
    assert (await _ask(w))["status"] == "approved"
    await w.mgr.set_mode(w.sess, SUPERVISOR, w.lch.launch_id, "definition")
    assert (await _ask(w))["status"] == "pending"


async def test_switch_auto_definition_to_always() -> None:
    w = await _world(mode="auto", types=())
    await w.mgr.set_mode(w.sess, OPERATOR, w.lch.launch_id, "always")
    assert (await _ask(w, type="anything"))["status"] == "pending"


async def test_set_mode_errors() -> None:
    w = await _world()
    with pytest.raises(ToolError) as exc:
        await w.mgr.set_mode(w.sess, OPERATOR, w.lch.launch_id, "by_type")
    assert _code(exc) is ErrorCode.APPROVAL_INVALID
    with pytest.raises(ToolError) as exc:
        await w.mgr.set_mode(w.sess, OPERATOR, "lch_nope", "auto")
    assert _code(exc) is ErrorCode.LAUNCH_NOT_FOUND


async def test_pending_limit() -> None:
    w = await _world()
    for _ in range(5):
        await _ask(w)
    with pytest.raises(ToolError) as exc:
        await _ask(w)
    assert _code(exc) is ErrorCode.APPROVAL_PENDING_LIMIT
    assert len(w.mgr.list(w.sess)["requests"]) == 5


async def test_pending_limit_setting() -> None:
    w = await _world(env={"SW_APPROVAL_PENDING_MAX": "1"})
    await _ask(w)
    with pytest.raises(ToolError) as exc:
        await _ask(w)
    assert _code(exc) is ErrorCode.APPROVAL_PENDING_LIMIT


async def test_only_the_launched_agent_asks_and_reads_its_own() -> None:
    w = await _world()
    # A participant that joined with a join token (not launched).
    from sessionweave.compositions import now_ms
    token, _ = w.sess.auth.mint_join(now_ms())
    other = await _join(w.deps, w.sid, token)
    stranger = Principal("participant", other["participant_id"])
    with pytest.raises(ToolError) as exc:
        await _ask(w, principal=stranger)
    assert _code(exc) is ErrorCode.APPROVAL_NOT_LAUNCHED_AGENT
    for who in (Principal("creator"), Principal("supervisor"), Principal("admin")):
        with pytest.raises(ToolError) as exc:
            await _ask(w, principal=who)
        assert _code(exc) is ErrorCode.APPROVAL_NOT_LAUNCHED_AGENT
    assert w.mgr.list(w.sess, state="all")["requests"] == []
    req = await _ask(w)
    with pytest.raises(ToolError) as exc:
        await w.mgr.wait(w.sess, stranger, req["request_id"], 0)
    assert _code(exc) is ErrorCode.APPROVAL_FORBIDDEN
    # deciders read any request of the session
    for who in (Principal("creator"), Principal("supervisor"), Principal("admin")):
        assert (await w.mgr.wait(w.sess, who, req["request_id"], 0))["status"] == "pending"
    with pytest.raises(ToolError) as exc:
        await w.mgr.wait(w.sess, Principal("joiner"), req["request_id"], 0)
    assert _code(exc) is ErrorCode.APPROVAL_FORBIDDEN


def test_participant_is_not_a_decider() -> None:
    sess: Any = object()
    with pytest.raises(ToolError) as exc:
        actor_from_principal(sess, Principal("participant", "p_1"))
    assert _code(exc) is ErrorCode.APPROVAL_FORBIDDEN
    assert actor_from_principal(sess, Principal("creator")) == ApprovalActor("operator")
    assert actor_from_principal(sess, Principal("creator", account_id="acc_1")) == \
        ApprovalActor("operator", "acc_1")
    assert actor_from_principal(sess, Principal("supervisor")) == ApprovalActor("supervisor")
    assert actor_from_principal(sess, Principal("admin")) == ApprovalActor("admin")


async def test_decide_twice_and_concurrently() -> None:
    w = await _world()
    req = await _ask(w)
    await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "approve", None)
    with pytest.raises(ToolError) as exc:
        await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "deny", None)
    assert _code(exc) is ErrorCode.APPROVAL_DECIDED
    assert w.mgr.get(req["request_id"]).status == "approved"  # type: ignore[union-attr]
    req2 = await _ask(w)
    results = await asyncio.gather(
        w.mgr.decide(w.sess, OPERATOR, req2["request_id"], "approve", None),
        w.mgr.decide(w.sess, SUPERVISOR, req2["request_id"], "deny", None),
        return_exceptions=True)
    ok = [r for r in results if isinstance(r, dict)]
    errors = [r for r in results if isinstance(r, ToolError)]
    assert len(ok) == 1 and len(errors) == 1
    assert errors[0].code is ErrorCode.APPROVAL_DECIDED
    assert w.mgr.get(req2["request_id"]).status == ok[0]["status"]  # type: ignore[union-attr]


async def test_bad_decision_and_reason() -> None:
    w = await _world()
    req = await _ask(w)
    with pytest.raises(ToolError) as exc:
        await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "maybe", None)
    assert _code(exc) is ErrorCode.APPROVAL_INVALID
    with pytest.raises(ToolError) as exc:
        await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "deny", "x" * 501)
    assert _code(exc) is ErrorCode.APPROVAL_INVALID
    assert w.mgr.get(req["request_id"]).status == "pending"  # type: ignore[union-attr]


@pytest.mark.parametrize("type, description", [
    ("", "d"), ("x" * 101, "d"), ("a\x00b", "d"), (5, "d"),
    ("network", ""), ("network", "   "), ("network", "x" * 2001), ("network", None),
])
async def test_invalid_request(type: Any, description: Any) -> None:
    w = await _world()
    with pytest.raises(ToolError) as exc:
        await w.mgr.request(w.sess, w.agent, type=type, description=description)
    assert _code(exc) is ErrorCode.APPROVAL_INVALID
    assert w.mgr.list(w.sess, state="all")["requests"] == []


async def test_launch_stopped_cancels_and_wakes() -> None:
    w = await _world()
    req = await _ask(w)
    waiter = asyncio.create_task(w.mgr.wait(w.sess, w.agent, req["request_id"], 10))
    await asyncio.sleep(0)
    assert w.agent.participant_id is not None
    await w.sess.remove_participant(w.agent.participant_id, halt_message="bye")
    got = await asyncio.wait_for(waiter, 1)
    assert got["status"] == "cancelled" and got["decided_by"] is None
    assert w.lch.status == "stopped"
    with pytest.raises(ToolError) as exc:
        await _ask(w)
    assert _code(exc) is ErrorCode.APPROVAL_NOT_LAUNCHED_AGENT
    await asyncio.sleep(0.01)
    assert (OWNER, "approval.decided", {
        "session_id": w.sid, "request_id": req["request_id"], "status": "cancelled",
        "by_role": None}) in w.events


async def test_session_cold_cancels() -> None:
    w = await _world()
    req = await _ask(w)
    waiter = asyncio.create_task(w.mgr.wait(w.sess, w.agent, req["request_id"], 10))
    await asyncio.sleep(0)
    w.deps.launches.session_cold(w.sid)
    got = await asyncio.wait_for(waiter, 1)
    assert got["status"] == "cancelled" and w.lch.reason == "session_cold"


async def test_launcher_lost_cancels() -> None:
    w = await _world()
    req = await _ask(w)
    w.deps.launchers.unregister(w.lch.launcher_id)  # the socket closed: grace armed
    assert w.mgr.get(req["request_id"]).status == "pending"  # type: ignore[union-attr]
    w.deps.launches._on_lost(w.lch.launch_id)  # what the grace timer calls
    assert w.lch.reason == "launcher_lost"
    assert w.mgr.get(req["request_id"]).status == "cancelled"  # type: ignore[union-attr]


async def test_launcher_reports_stopped_cancels() -> None:
    w = await _world()
    req = await _ask(w)
    w.deps.launches.on_stopped(w.lch.launcher_id,
                               {"launch_id": w.lch.launch_id, "reason": "exited"})
    assert w.lch.status == "stopped"
    assert w.mgr.get(req["request_id"]).status == "cancelled"  # type: ignore[union-attr]


async def test_session_end_cancels() -> None:
    w = await _world()
    req = await _ask(w)
    await w.deps.registry.delete(w.sid, reason="host_deleted")
    stored = w.mgr.get(req["request_id"])
    assert stored is not None and stored.status == "cancelled" and stored.timer is None


async def test_unknown_id_and_other_session() -> None:
    w = await _world()
    req = await _ask(w)
    with pytest.raises(ToolError) as exc:
        await w.mgr.wait(w.sess, w.agent, "agr_" + "0" * 16, 0)
    assert _code(exc) is ErrorCode.APPROVAL_NOT_FOUND
    with pytest.raises(ToolError) as exc:
        await w.mgr.decide(w.sess, OPERATOR, "agr_nope", "approve", None)
    assert _code(exc) is ErrorCode.APPROVAL_NOT_FOUND
    made = await _session(w.deps)
    other = w.deps.registry.get(made["session_id"])
    assert other is not None
    with pytest.raises(ToolError) as exc:
        await w.mgr.decide(other, OPERATOR, req["request_id"], "approve", None)
    assert _code(exc) is ErrorCode.APPROVAL_NOT_FOUND


async def test_description_and_reason_redacted() -> None:
    w = await _world()
    secret = "abcdefghijklmnopqrstuvwxyz0123456789ABCD"
    req = await _ask(w, description=f"use token=abc123 and {secret} then\x1b[31m go")
    assert "abc123" not in req["description"] and secret not in req["description"]
    assert "token=[REDACTED]" in req["description"] and "\x1b" not in req["description"]
    typed = await _ask(w, type="use key=s3cr3t")
    assert typed["type"] == "use key=[REDACTED]"
    out = await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "deny",
                             "password=hunter2 is wrong")
    assert out["reason"] == "password=[REDACTED] is wrong"
    stored = w.mgr.get(req["request_id"])
    assert stored is not None and "abc123" not in stored.description


@pytest.mark.parametrize("text, expected", [
    ("token=abc", "token=[REDACTED]"),
    ("API_KEY = 'x y'", "API_KEY = [REDACTED]"),
    ("secret=s3cr3t&next=1", "secret=[REDACTED]&next=1"),
    ("db_password=\"p w\" x", "db_password=[REDACTED] x"),
    ("Authorization: Bearer abc def\nnext", "Authorization: [REDACTED]\nnext"),
    ("x " + "a" * 32 + " y", "x [REDACTED] y"),
    ("password: hunter2 next", "password: [REDACTED] next"),
    ('{"token": "abc def", "n": 1}', '{"token": [REDACTED], "n": 1}'),
    ("{'api_key': 'x'}", "{'api_key': [REDACTED]}"),
    ("secret: 's p'", "secret: [REDACTED]"),
    ("key: v1 then", "key: [REDACTED] then"),
    ('{"token":123}', '{"token":[REDACTED]}'),
    ("Key = x", "Key = [REDACTED]"),
    ("token=abc}def x", "token=[REDACTED] x"),
    ("key: a]b c", "key: [REDACTED] c"),
    ('{"secret":abc}', '{"secret":[REDACTED]}'),
    ("['token': x]", "['token': [REDACTED]]"),
    ('"token"=abc}x', '"token"=[REDACTED]}x'),
    ("'api_key' = 's p' z", "'api_key' = [REDACTED] z"),
    ("short a" * 3, "short a" * 3),
    ("keyboard layout", "keyboard layout"),
])
def test_redact_secrets(text: str, expected: str) -> None:
    assert redact_secrets(text) == expected


async def test_listed_type_is_never_redacted() -> None:
    label = "changes_to_local_configuration_files"
    w = await _world(mode="by_type", types=(label, "network"))
    req = await _ask(w, type=f"  {label.upper()} ")
    assert req["type"] == label.upper() and req["type_listed"] is True
    # Not listed: the same long label is redacted (it looks like a token).
    other = await _ask(w, type=label + "_x")
    assert other["type"] == "[REDACTED]" and other["type_listed"] is False


async def test_account_events_carry_no_description() -> None:
    w = await _world()
    req = await _ask(w, description="the secret plan")
    await w.mgr.decide(w.sess, OPERATOR, req["request_id"], "approve", "fine")
    await w.mgr.set_mode(w.sess, SUPERVISOR, w.lch.launch_id, "always")
    kinds = [(a, k) for a, k, _ in w.events]
    assert kinds == [(OWNER, "approval.pending"), (OWNER, "approval.decided"),
                     (OWNER, "approval.mode")]
    pending, decided, mode = (d for _, _, d in w.events)
    assert pending == {"session_id": w.sid, "request_id": req["request_id"],
                       "launch_id": w.lch.launch_id, "profile_id": "worker",
                       "machine": "box", "type": "network",
                       "expires_at_ms": req["expires_at_ms"]}
    assert decided == {"session_id": w.sid, "request_id": req["request_id"],
                       "status": "approved", "by_role": "operator"}
    assert mode == {"session_id": w.sid, "launch_id": w.lch.launch_id, "mode": "always",
                    "by_role": "supervisor"}
    for _, _, data in w.events:
        assert "the secret plan" not in repr(data) and "fine" not in repr(data)


async def test_open_mode_emits_no_account_events() -> None:
    w = await _world(owner=None)
    req = await _ask(w)
    await w.mgr.decide(w.sess, ApprovalActor("operator"), req["request_id"], "deny", None)
    await w.mgr.set_mode(w.sess, ApprovalActor("operator"), w.lch.launch_id, "auto")
    assert w.events == []


async def test_list_and_prune_after_an_hour() -> None:
    w = await _world()
    a, b = await _ask(w), await _ask(w)
    await w.mgr.decide(w.sess, OPERATOR, a["request_id"], "approve", None)
    pending = w.mgr.list(w.sess)
    assert [r["request_id"] for r in pending["requests"]] == [b["request_id"]]
    assert [e["launch_id"] for e in pending["agents"]] == [w.lch.launch_id]
    every = w.mgr.list(w.sess, state="all")
    assert {r["request_id"] for r in every["requests"]} == {a["request_id"], b["request_id"]}
    with pytest.raises(ToolError) as exc:
        w.mgr.list(w.sess, state="done")
    assert _code(exc) is ErrorCode.APPROVAL_INVALID
    w.clock.now += KEEP_FINAL_MS + 1
    every = w.mgr.list(w.sess, state="all")
    assert [r["request_id"] for r in every["requests"]] == [b["request_id"]]
    with pytest.raises(ToolError) as exc:
        await w.mgr.wait(w.sess, w.agent, a["request_id"], 0)
    assert _code(exc) is ErrorCode.APPROVAL_NOT_FOUND


async def test_cancel_timers() -> None:
    w = await _world()
    req = await _ask(w)
    stored = w.mgr.get(req["request_id"])
    assert stored is not None and stored.timer is not None
    handle = stored.timer
    blocker = asyncio.Event()
    w.mgr._spawn(blocker.wait())
    await asyncio.sleep(0)
    (task,) = w.mgr._tasks
    w.mgr.cancel_timers()
    assert handle.cancelled() and stored.timer is None
    await asyncio.sleep(0)
    assert task.cancelled()


def test_approval_settings_clamped() -> None:
    s = approval_settings({})
    assert (s.timeout_s, s.pending_max) == (1800, 5)
    s = approval_settings({"SW_APPROVAL_TIMEOUT_S": "1", "SW_APPROVAL_PENDING_MAX": "99"})
    assert (s.timeout_s, s.pending_max) == (5, 50)
    s = approval_settings({"SW_APPROVAL_TIMEOUT_S": "999999", "SW_APPROVAL_PENDING_MAX": "0"})
    assert (s.timeout_s, s.pending_max) == (86400, 1)
    s = approval_settings({"SW_APPROVAL_TIMEOUT_S": "x", "SW_APPROVAL_PENDING_MAX": ""})
    assert (s.timeout_s, s.pending_max) == (1800, 5)


# --- the launch's approval comes from the stored definition (Ruling 10) ---------------


@dataclass
class _Row:
    definition: dict[str, Any]
    state: str = "applied"


class _Store:
    def __init__(self, row: _Row | None, fail: bool = False) -> None:
        self.row, self.fail = row, fail
        self.calls: list[tuple[str, str, str]] = []

    async def get_definition(self, account_id: str, key: str, def_id: str) -> _Row:
        self.calls.append((account_id, key, def_id))
        if self.fail:
            raise RuntimeError("db down")
        if self.row is None:
            raise ToolError(ErrorCode.DEFINITION_NOT_FOUND, "no such definition")
        return self.row


@pytest.mark.parametrize("store, expected", [
    (None, ("auto", ())),
    (_Store(None), ("auto", ())),
    (_Store(_Row({"approval": {"mode": "by_type", "types": ["network", "db"]}})),
     ("by_type", ("network", "db"))),
    (_Store(_Row({"approval": {"mode": "always", "types": []}})), ("always", ())),
    (_Store(_Row({})), ("auto", ())),
    (_Store(_Row({"approval": {"policy": "auto", "patterns": []}})), ("auto", ())),
    # a legacy listed/always row reads as rejected (machines._def_row)
    (_Store(_Row({"approval": {"policy": "listed", "patterns": []}}, state="rejected")),
     ("always", ())),
    (_Store(_Row({"approval": {"mode": "by_type", "types": ["x"]}}, state="rejected")),
     ("always", ())),
    (_Store(_Row({"approval": {"mode": "sometimes"}})), ("always", ())),
    (_Store(None, fail=True), ("always", ())),
])
async def test_launch_approval_from_stored_definition(store: Any, expected: Any) -> None:
    deps = _deps()
    deps.machines = store
    _lid, conn = _register(deps, None, KEY, "worker")
    made = await _session(deps)
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    out = await deps.launches.launch(
        sess, Principal("creator"), {"task": "t", "launcher_key": KEY, "profile_id": "worker"},
        broker_url=None, owner_name=None)
    lch = deps.launches.get(out["launch_id"])
    assert lch is not None
    assert (lch.approval_definition_mode, lch.approval_types) == expected
    assert lch.approval_mode == "definition"
    assert conn.frames("launch")  # the order went out
    if isinstance(store, _Store):
        assert store.calls == [("", KEY, "worker")]


@pytest.mark.parametrize("name", [
    "mcp__plugin_sessionweave_sessionweave__remote_control",
    "mcp__plugin_sessionweave_sessionweave__remote_send",
    "mcp__Claude_Browser__take_screenshot_of_the_whole_page",
    "mcp__sessionweave__account_token_create",
])
def test_redact_keeps_mcp_tool_identifiers(name: str) -> None:
    assert len(name) >= 32 or name.startswith("mcp__")
    assert redact_secrets(f"[tool: {name}] ran") == f"[tool: {name}] ran"


@pytest.mark.parametrize("text", [
    "mcp__srv__" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6",       # random tail
    "mcp__" + "Zq8x" * 12 + "__tool",                         # random server part
    "mcp__srv__x" + "Qw3rT7yU1iO5pA9s" + "D2fG6hJ0kL4zX8cV",
    "mcp__srv__3f9a1c2e-7b4d-4e8a-9c1f-5d2b8a6e4f10",           # uuid tail
    "mcp__srv__abc_x7Kd92Lq3Zp_def_ghijkl",                      # short random word
    "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6q7",                     # plain secret
    "mcp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6",               # single underscore
])
def test_redact_still_hides_secrets_that_look_like_mcp_names(text: str) -> None:
    assert redact_secrets(text) == "[REDACTED]"
    assert redact_secrets(f"key={text}") == "key=[REDACTED]"
