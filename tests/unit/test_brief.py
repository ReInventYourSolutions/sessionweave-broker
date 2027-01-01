from __future__ import annotations

from typing import Any

from sessionweave.brief import BriefUpgrades, render_brief

BASE = "https://broker.sessionweave.com"
SID = "abc123"


def _render(
    purpose: dict[str, Any] | None, upgrades: BriefUpgrades = BriefUpgrades()  # noqa: B008
) -> str:
    return render_brief(base_url=BASE, session_id=SID, purpose=purpose, upgrades=upgrades)


def test_includes_base_url_and_sid_and_bearer_rule():
    out = _render({"kind": "demo"})
    assert BASE in out
    assert SID in out
    assert "Authorization: Bearer" in out


def test_non_blocking_warning_present():
    out = _render(None)
    assert "do NOT open a WebSocket" in out
    assert "inbox/wait" in out


def test_purpose_your_role():
    out = _render({"kind": "ttt", "your_role": "O", "instructions": "X first"})
    assert "your role: `O`" in out
    assert "X first" in out


def test_purpose_available_roles():
    out = _render({"available_roles": ["X", "O"]})
    assert "available roles:" in out
    assert "`X`" in out and "`O`" in out


def test_purpose_none():
    out = _render(None)
    assert "No machine-readable purpose" in out


def test_upgrades_gated_off_by_default():
    out = _render({"kind": "demo"}, BriefUpgrades())
    assert "Ask your operator" in out


def test_upgrades_emitted_when_configured():
    up = BriefUpgrades(
        skill_url="https://x/skill",
        mcp_snippet_url="https://x/mcp",
        runner_install_url="https://x/run",
    )
    out = _render({"kind": "demo"}, up)
    assert "https://x/skill" in out
    assert "https://x/mcp" in out
    assert "https://x/run" in out
    assert "Ask your operator" not in out


def test_join_example_uses_the_purpose_role_and_capabilities():
    out = _render({"your_role": "reviewer", "your_capabilities": ["review"]})
    assert '-d \'{"role": "reviewer", "capabilities": ["review"]}\'' in out
    assert '"role":"worker"' not in out
    assert "your capabilities: `review`" in out


def test_join_example_with_a_single_available_role():
    out = _render({"available_roles": ["solver"]})
    assert '{"role": "solver", "capabilities": ["respond"]}' in out


def test_join_example_with_several_roles_names_no_fixed_role():
    out = _render({"available_roles": ["a", "b"]})
    assert '"role": "<role the purpose asks for>"' in out


def test_join_example_escapes_single_quotes_for_the_shell():
    out = _render({"your_role": "o'brien"})
    assert "o'\\''brien" in out


def test_brief_states_runtime_limit_payload_and_leave_status():
    out = _render({"kind": "demo"})
    assert "wait_already_in_flight" in out
    assert "inbox/drain" in out
    assert "goes inside `payload`" in out
    assert "204 No Content" in out


def test_brief_describes_halt_without_leaving_and_note_replies():
    out = _render({"kind": "demo"})
    assert "do not leave" in out
    assert "/supervisor/notes/<note_id>/replies" in out
    assert "participant_removed" in out


def test_brief_carries_the_mid_execution_note_check() -> None:
    """The non-blocking note check is in the brief itself, not only the skill."""
    out = _render({"kind": "demo"})
    assert f"{BASE}/v1/sessions/{SID}/participants/me/inbox/wait" in out
    assert '{"names":["supervisor.note"],"timeout_seconds":0}' in out
    assert "other events stay queued" in out


def test_brief_keeps_note_replies_to_what_is_needed() -> None:
    out = _render({"kind": "demo"})
    assert "Do not reply to `halt`, `continue` or `redirect` just to acknowledge" in out
    assert "Always reply to a private note" in out
    assert "reaches every participant" in out


def test_brief_leave_step_excludes_removal_and_session_end() -> None:
    out = _render({"kind": "demo"})
    leave = out[out.index("**Leave**"):]
    assert "`participant_removed`" in leave
    assert "`session.ended`" in leave
    assert "just stop" in leave


def test_brief_has_journal_undo_lines_and_stays_small():
    out = _render({"kind": "demo"})
    assert "kind `undo`" in out
    assert '"outcome"' in out
    assert "private per-session journal" in out
    assert "language of the request" in out
    # Baseline before phase 3 was 5810 bytes for this render; budget is +1 KB.
    assert len(out.encode()) <= 5810 + 1024


def test_brief_says_only_the_coordinator_requests_agents() -> None:
    out = _render({"kind": "demo"})
    assert "Only the session's coordinator" in out
    assert "ask it" in out


def test_brief_says_what_to_do_with_a_cancelled_command() -> None:
    out = _render({"kind": "demo"})
    wait = out[out.index("**Wait for events"):out.index("**Respond to a command**")]
    assert "`command.cancelled`" in wait
    assert "stop that command and do not answer it" in wait


def test_join_example_without_role_or_capabilities_offers_respond() -> None:
    """Same default as the skill: an empty list matches no capability filter."""
    for purpose in (None, {"kind": "demo"}, {"available_roles": ["a", "b"]}):
        assert '"capabilities": ["respond"]' in _render(purpose)


def test_join_example_keeps_what_the_purpose_gives() -> None:
    assert '{"role": "O", "capabilities": []}' in _render({"your_role": "O"})
    out = _render({"your_capabilities": ["review"]})
    assert '"capabilities": ["review"]' in out


def test_brief_reads_available_roles_given_as_objects() -> None:
    """The form the skill documents (§6.4): {role, capabilities?, description?}."""
    out = _render({"available_roles": [{"role": "solver", "capabilities": ["math"]}]})
    assert '{"role": "solver", "capabilities": ["math"]}' in out
    assert "available roles: `solver` — pick one." in out
    out = _render({"available_roles": [{"role": "solver", "description": "solves"}]})
    assert '{"role": "solver", "capabilities": ["respond"]}' in out
    out = _render({"available_roles": [{"role": "a"}, "b"]})
    assert "available roles: `a`, `b` — pick one." in out
    assert '"role": "<role the purpose asks for>", "capabilities": ["respond"]' in out


def test_brief_ignores_malformed_available_roles() -> None:
    bad: list[Any] = [7, None, ["x"], {"name": "zzz"}, {"role": 7}, ""]
    out = _render({"available_roles": [*bad, {"role": "solver", "capabilities": "nope"}]})
    assert '{"role": "solver", "capabilities": ["respond"]}' in out
    assert "available roles: `solver` — pick one." in out
    mixed = [7, "math", None, {"zzz": 1}, ["x"]]
    out = _render({"available_roles": [{"role": "solver", "capabilities": mixed}]})
    assert '{"role": "solver", "capabilities": ["math"]}' in out
    assert "zzz" not in out
    out = _render({"available_roles": [{"role": "solver", "capabilities": [7]}]})
    assert '{"role": "solver", "capabilities": ["respond"]}' in out
    for roles in (bad, "solver"):
        out = _render({"available_roles": roles})
        assert "available roles" not in out
        assert "zzz" not in out
        assert '"role": "<role the purpose asks for>"' in out


def test_brief_limits_private_note_replies_to_kind_note() -> None:
    out = " ".join(_render({"kind": "demo"}).split())
    assert "Always reply to a private note of kind `note`" in out
    assert "and always to `undo`" in out
    assert "they get no answer, even when addressed only to you" in out
