"""The coordinator opt-in: a composition's coordinator decides its members'
approvals only when the definition sets ``coordinator_approvals: true``;
never ``auto``, ``definition`` only over a non-``auto`` definition, never
its own requests."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from sessionweave.access import Principal, resolve_principal
from sessionweave.approvals_api import approval_actor_for_token
from sessionweave.compositions import validate_composition
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.launches import Launch
from sessionweave.session import Session
from sessionweave.tools import ToolDeps
from tests.unit.composer_harness import (
    ORIGIN,
    core,
    definition,
    join_order,
    key,
    prof,
    register,
    settle,
    start,
)

BRIEF_SENTENCE = "approval_decide"


@dataclass
class _Team:
    deps: ToolDeps
    out: dict[str, Any]
    sess: Session
    coord_token: str
    coord_lch: Launch
    member_token: str
    member: Principal
    member_lch: Launch


async def _team(deps: ToolDeps, *, enabled: bool | None) -> _Team:
    conn = register(deps, 1, prof("coord", coordinator=True), prof("obs"))
    d = definition(key(1))
    if enabled is not None:
        d["coordinator_approvals"] = enabled
    out = await start(deps, d)
    (order,) = conn.frames("launch")
    coord = await join_order(deps, order)
    await settle()
    sess = deps.registry.get(out["session_id"])
    assert sess is not None and sess.coordinator_id == coord["participant_id"]
    made = await deps.launches.launch(
        sess, Principal("creator"),
        {"task": "t", "launcher_key": key(1), "profile_id": "obs"},
        broker_url=None, owner_name=None)
    member = await join_order(deps, conn.frames("launch")[-1])
    await settle()
    member_lch = deps.launches.get(made["launch_id"])
    coord_lch = deps.launches.get(out["coordinator_launch_id"])
    assert member_lch is not None and member_lch.status == "joined"
    assert coord_lch is not None and coord_lch.status == "joined"
    member_lch.approval_definition_mode = "by_type"
    member_lch.approval_types = ("network",)
    return _Team(deps, out, sess, coord["participant_token"], coord_lch,
                 member["participant_token"],
                 Principal("participant", member["participant_id"]), member_lch)


async def _member_ask(t: _Team) -> dict[str, Any]:
    return await t.deps.approvals.request(t.sess, t.member, type="network",
                                          description="curl example.org")


async def _coord_actor(t: _Team) -> Any:
    _sess, actor = await approval_actor_for_token(t.deps, t.sess.session_id, t.coord_token)
    return actor


def _forbidden(exc: pytest.ExceptionInfo[ToolError]) -> None:
    assert exc.value.code == ErrorCode.APPROVAL_FORBIDDEN


# --- the definition ------------------------------------------------------------------


def test_definition_field_validated_and_defaults_false() -> None:
    d = definition(key(1))
    assert validate_composition(d).coordinator_approvals is False
    assert validate_composition(d).to_json()["coordinator_approvals"] is False
    assert validate_composition({**d, "coordinator_approvals": True}).coordinator_approvals
    for bad in (1, "true", None, [True]):
        with pytest.raises(ToolError) as exc:
            validate_composition({**d, "coordinator_approvals": bad})
        assert exc.value.code == ErrorCode.INVALID_REQUEST
        assert "coordinator_approvals must be a boolean" in exc.value.message


async def test_view_and_brief_show_the_opt_in(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        view = await deps.compositions.get(t.out["composition_id"], t.out["creator_token"],
                                           ORIGIN)
        assert view["definition"]["coordinator_approvals"] is True
        assert BRIEF_SENTENCE in view["brief"] and "approval_mode" in view["brief"]
    (tmp_path / "off").mkdir()
    async with core(tmp_path / "off") as deps:
        t = await _team(deps, enabled=None)
        view = await deps.compositions.get(t.out["composition_id"], t.out["creator_token"],
                                           ORIGIN)
        assert view["definition"]["coordinator_approvals"] is False
        assert BRIEF_SENTENCE not in view["brief"]


# --- disabled ------------------------------------------------------------------------


async def test_disabled_coordinator_is_forbidden_everywhere(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=False)
        req = await _member_ask(t)
        with pytest.raises(ToolError) as exc:
            await _coord_actor(t)  # list, decide and mode all resolve the actor
        _forbidden(exc)
        principal = await resolve_principal(deps, t.sess.session_id, t.coord_token)
        with pytest.raises(ToolError) as exc:
            await deps.approvals.wait(t.sess, principal, req["request_id"], 0)
        _forbidden(exc)


# --- enabled -------------------------------------------------------------------------


async def test_enabled_coordinator_lists_reads_and_approves(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        req = await _member_ask(t)
        actor = await _coord_actor(t)
        assert actor.role == "coordinator"
        assert actor.participant_id == t.sess.coordinator_id
        listed = deps.approvals.list(t.sess, state="pending")
        assert [r["request_id"] for r in listed["requests"]] == [req["request_id"]]
        principal = await resolve_principal(deps, t.sess.session_id, t.coord_token)
        read = await deps.approvals.wait(t.sess, principal, req["request_id"], 0)
        assert read["status"] == "pending"
        out = await deps.approvals.decide(t.sess, actor, req["request_id"], "approve", "ok")
        assert out["status"] == "approved"
        assert out["decided_by"] == {"role": "coordinator", "account_id": None}


async def test_enabled_coordinator_denies(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        req = await _member_ask(t)
        out = await deps.approvals.decide(t.sess, await _coord_actor(t), req["request_id"],
                                          "deny", None)
        assert out["status"] == "denied" and out["decided_by"]["role"] == "coordinator"


async def test_enabled_coordinator_modes(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        actor = await _coord_actor(t)
        lid = t.member_lch.launch_id
        entry = await deps.approvals.set_mode(t.sess, actor, lid, "always")
        assert entry["mode"] == "always"
        entry = await deps.approvals.set_mode(t.sess, actor, lid, "definition")
        assert entry["mode"] == "definition" and entry["definition_mode"] == "by_type"
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, actor, lid, "auto")
        _forbidden(exc)
        assert t.member_lch.approval_mode == "definition"
        # ``definition`` over an ``auto`` definition would be auto: refused.
        t.member_lch.approval_definition_mode = "auto"
        await deps.approvals.set_mode(t.sess, actor, lid, "always")
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, actor, lid, "definition")
        _forbidden(exc)
        assert t.member_lch.approval_mode == "always"


async def test_coordinator_never_decides_its_own_requests(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        t.coord_lch.approval_definition_mode = "always"
        coord = Principal("participant", t.sess.coordinator_id)
        own = await deps.approvals.request(t.sess, coord, type="x", description="d")
        assert own["status"] == "pending"
        actor = await _coord_actor(t)
        with pytest.raises(ToolError) as exc:
            await deps.approvals.decide(t.sess, actor, own["request_id"], "approve", None)
        _forbidden(exc)
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, actor, t.coord_lch.launch_id, "always")
        _forbidden(exc)
        assert deps.approvals.get(own["request_id"]).status == "pending"  # type: ignore[union-attr]
        # The operator still decides the coordinator's requests.
        _s, operator = await approval_actor_for_token(
            deps, t.sess.session_id, t.out["creator_token"])
        out = await deps.approvals.decide(t.sess, operator, own["request_id"], "approve", None)
        assert out["status"] == "approved" and out["decided_by"]["role"] == "operator"


async def test_member_is_never_a_decider(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        with pytest.raises(ToolError) as exc:
            await approval_actor_for_token(deps, t.sess.session_id, t.member_token)
        _forbidden(exc)


async def test_moved_coordinator_loses_the_power(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        t.sess.coordinator_id = None
        with pytest.raises(ToolError) as exc:
            await _coord_actor(t)
        _forbidden(exc)


async def test_account_events_carry_the_coordinator_role(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        seen: list[tuple[str, dict[str, Any]]] = []

        async def emit(account_id: str, kind: str, data: dict[str, Any]) -> None:
            seen.append((kind, data))

        deps.approvals._emit_account = emit
        t.sess.auth._owner_account_id = "acc_x"
        req = await _member_ask(t)
        actor = await _coord_actor(t)
        await deps.approvals.decide(t.sess, actor, req["request_id"], "approve", None)
        await deps.approvals.set_mode(t.sess, actor, t.member_lch.launch_id, "always")
        by = {kind: data.get("by_role") for kind, data in seen}
        assert by["approval.decided"] == "coordinator"
        assert by["approval.mode"] == "coordinator"
