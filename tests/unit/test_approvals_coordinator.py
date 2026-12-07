"""The coordinator opt-in: a composition's coordinator decides its members'
approvals only when the definition sets ``coordinator_approvals: true``;
never ``auto``, ``definition`` only over a non-``auto`` definition, never
its own requests."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from sessionweave import composition_actions as actions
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
    conn = register(deps, 1, prof("coord", coordinator=True), prof("obs", max_instances=5),
                    prof("other"))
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


# --- never more autonomy than the operator delegated (Ruling 18) --------------------


async def _operator_actor(t: _Team) -> Any:
    _s, actor = await approval_actor_for_token(t.deps, t.sess.session_id,
                                               t.out["creator_token"])
    return actor


async def test_coordinator_cannot_lift_the_operators_override(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        lid = t.member_lch.launch_id
        coord, operator = await _coord_actor(t), await _operator_actor(t)
        await deps.approvals.set_mode(t.sess, operator, lid, "always")
        assert t.member_lch.approval_mode_by == {"role": "operator", "account_id": None}
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, coord, lid, "definition")
        _forbidden(exc)
        assert "set itself" in exc.value.message
        # Repeating the operator's ``always`` does not make it the coordinator's.
        await deps.approvals.set_mode(t.sess, coord, lid, "always")
        assert t.member_lch.approval_mode_by == {"role": "operator", "account_id": None}
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, coord, lid, "definition")
        _forbidden(exc)
        assert t.member_lch.approval_mode == "always"
        # A supervisor's (or admin's) override is protected the same way.
        from sessionweave.approvals import ApprovalActor

        await deps.approvals.set_mode(t.sess, ApprovalActor("supervisor"), lid, "always")
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, coord, lid, "definition")
        _forbidden(exc)
        # The operator lifts it; then the coordinator's own override is its to lift.
        await deps.approvals.set_mode(t.sess, operator, lid, "definition")
        assert t.member_lch.approval_mode_by is None
        await deps.approvals.set_mode(t.sess, coord, lid, "always")
        assert t.member_lch.approval_mode_by == {"role": "coordinator", "account_id": None}
        entry = await deps.approvals.set_mode(t.sess, coord, lid, "definition")
        assert entry["mode"] == "definition"


async def test_coordinator_may_tighten_an_operators_auto(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        lid = t.member_lch.launch_id
        coord, operator = await _coord_actor(t), await _operator_actor(t)
        await deps.approvals.set_mode(t.sess, operator, lid, "auto")
        await deps.approvals.set_mode(t.sess, coord, lid, "always")
        # by_type (the definition) is still less autonomy than the operator's auto.
        entry = await deps.approvals.set_mode(t.sess, coord, lid, "definition")
        assert entry["mode"] == "definition"


async def _restart(t: _Team, monkeypatch: pytest.MonkeyPatch, *,
                   profile_id: str | None = None) -> Launch:
    async def stopped(lch: Launch, timeout: float) -> bool:
        return True

    monkeypatch.setattr(t.deps.launches, "wait_stopped", stopped)
    t.deps.compositions.relaunch_wait_s = 0.05
    cid = t.out["composition_id"]
    if profile_id is None:
        out = await actions.member_restart(t.deps.compositions, cid,
                                           t.member_lch.launch_id, t.coord_token, ORIGIN)
    else:
        out = await actions.member_replace(t.deps.compositions, cid,
                                           t.member_lch.launch_id, t.coord_token, ORIGIN,
                                           launcher_key=key(1), profile_id=profile_id)
    new = t.deps.launches.get(out["launch"]["launch_id"])
    assert new is not None and new.launch_id != t.member_lch.launch_id
    return new


async def test_operator_override_survives_a_coordinator_restart(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "always")
        new = await _restart(t, monkeypatch)
        assert new.profile_id == "obs"
        assert new.approval_mode == "always"
        assert new.approval_mode_by == {"role": "operator", "account_id": None}
        new.status = "joined"  # the restarted agent joined
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, await _coord_actor(t), new.launch_id,
                                          "definition")
        _forbidden(exc)


async def test_replace_with_the_same_profile_keeps_the_override(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "always")
        new = await _restart(t, monkeypatch, profile_id="obs")
        assert (new.approval_mode, new.approval_mode_by) == (
            "always", {"role": "operator", "account_id": None})


async def test_replace_with_another_profile_starts_at_definition(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "always")
        new = await _restart(t, monkeypatch, profile_id="other")
        assert new.profile_id == "other"
        assert (new.approval_mode, new.approval_mode_by) == ("definition", None)


async def _fresh_launch_by_coordinator(t: _Team, profile_id: str = "obs") -> Launch:
    """The coordinator stops the member and launches the profile again itself."""
    from sessionweave.tools import agents_launch

    await actions.member_stop(t.deps.compositions, t.out["composition_id"],
                              t.member_lch.launch_id, t.coord_token, ORIGIN)
    r = await agents_launch(t.deps, t.sess.session_id, t.coord_token,
                            {"task": "t", "launcher_key": key(1), "profile_id": profile_id},
                            broker_url=None)
    new = t.deps.launches.get(r["launch_id"])
    assert new is not None and new.launch_id != t.member_lch.launch_id
    return new


async def test_operator_override_applies_to_a_fresh_launch_of_the_profile(
        tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "always")
        new = await _fresh_launch_by_coordinator(t)
        assert (new.approval_mode, new.approval_mode_by) == (
            "always", {"role": "operator", "account_id": None})
        new.status = "joined"
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, await _coord_actor(t), new.launch_id,
                                          "definition")
        _forbidden(exc)
        # another profile is not affected
        other = await deps.launches.launch(
            t.sess, Principal("creator"),
            {"task": "t", "launcher_key": key(1), "profile_id": "other"},
            broker_url=None, owner_name=None)
        lch = deps.launches.get(other["launch_id"])
        assert lch is not None and (lch.approval_mode, lch.approval_mode_by) == (
            "definition", None)


async def test_operator_definition_clears_the_profile_override(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        operator = await _operator_actor(t)
        await deps.approvals.set_mode(t.sess, operator, t.member_lch.launch_id, "always")
        await deps.approvals.set_mode(t.sess, operator, t.member_lch.launch_id, "definition")
        assert deps.launches.operator_always(t.member_lch) is None
        new = await _fresh_launch_by_coordinator(t)
        assert (new.approval_mode, new.approval_mode_by) == ("definition", None)


async def test_coordinator_overrides_are_not_recorded_per_profile(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _coord_actor(t),
                                      t.member_lch.launch_id, "always")
        assert deps.launches.operator_always(t.member_lch) is None
        new = await _fresh_launch_by_coordinator(t)
        assert (new.approval_mode, new.approval_mode_by) == ("definition", None)


async def test_profile_overrides_go_with_the_session(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "always")
        assert deps.launches.operator_always(t.member_lch) is not None
        deps.launches.session_ended(t.sess.session_id, "deleted")
        assert deps.launches.operator_always(t.member_lch) is None


async def test_operator_auto_is_never_carried(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "auto")
        assert deps.launches.operator_always(t.member_lch) is None
        new = await _restart(t, monkeypatch)
        assert (new.approval_mode, new.approval_mode_by) == ("definition", None)


async def test_operator_auto_is_not_applied_to_a_fresh_launch(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        operator = await _operator_actor(t)
        await deps.approvals.set_mode(t.sess, operator, t.member_lch.launch_id, "always")
        # the operator's later auto lifts the recorded always and is not recorded itself
        await deps.approvals.set_mode(t.sess, operator, t.member_lch.launch_id, "auto")
        assert deps.launches.operator_always(t.member_lch) is None
        new = await _fresh_launch_by_coordinator(t)
        assert (new.approval_mode, new.approval_mode_by) == ("definition", None)


async def test_operator_always_wins_over_a_coordinator_carry(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        x = t.member_lch
        made = await deps.launches.launch(
            t.sess, Principal("creator"),
            {"task": "t", "launcher_key": key(1), "profile_id": "obs"},
            broker_url=None, owner_name=None)
        y = deps.launches.get(made["launch_id"])
        assert y is not None
        y.status = "joined"
        coord, operator = await _coord_actor(t), await _operator_actor(t)
        await deps.approvals.set_mode(t.sess, coord, y.launch_id, "always")
        assert y.approval_mode_by == {"role": "coordinator", "account_id": None}
        await deps.approvals.set_mode(t.sess, operator, x.launch_id, "always")
        t.member_lch = y  # restart y: its carried always was set by the coordinator
        new = await _restart(t, monkeypatch)
        assert (new.approval_mode, new.approval_mode_by) == (
            "always", {"role": "operator", "account_id": None})
        new.status = "joined"
        with pytest.raises(ToolError) as exc:
            await deps.approvals.set_mode(t.sess, coord, new.launch_id, "definition")
        _forbidden(exc)


async def test_same_profile_on_another_machine_is_also_always(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        t = await _team(deps, enabled=True)
        register(deps, 2, prof("obs"))
        await deps.approvals.set_mode(t.sess, await _operator_actor(t),
                                      t.member_lch.launch_id, "always")
        made = await deps.launches.launch(
            t.sess, Principal("creator"),
            {"task": "t", "launcher_key": key(2), "profile_id": "obs"},
            broker_url=None, owner_name=None)
        other = deps.launches.get(made["launch_id"])
        assert other is not None and other.launcher_key == key(2)
        # fail closed: the operator's always follows the profile to any machine
        assert (other.approval_mode, other.approval_mode_by) == (
            "always", {"role": "operator", "account_id": None})
