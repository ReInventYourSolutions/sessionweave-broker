"""Every MCP tool parameter must say what it is.

Tool-level descriptions were added earlier; parameter-level ones were
not, and all 53 parameters reached clients with nothing but a type. An
agent saw `target: object`, `payload: object`, `dispatch: string` and had
to guess — the tool description covered some of it in prose, but a
client that renders per-argument help, or a model filling arguments one
at a time, gets nothing from prose three paragraphs away.

The string-valued enums also become real JSON-schema `enum`s: a model
that sees the allowed values in the schema does not have to find them in
a description, and a wrong value is refused before it reaches the relay.

The required set is pinned so this change cannot quietly make an
optional argument mandatory, or the reverse.
"""
from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest

from sessionweave.mcp_adapter import HandleRegistry
from sessionweave.server import _build_fastmcp

# Snapshot taken before the change. Descriptions must not move these.
REQUIRED = {
    "session_create": [],
    "session_describe": ["session_id"],
    "session_update_purpose": ["session_id"],
    "session_join": ["session_id"],
    "session_resume": ["participant_token", "session_id"],
    "session_leave": [],
    "session_update_self": [],
    "session_list_participants": [],
    "session_check_inbox": [],
    "session_wait_for_event": ["session_id"],
    "session_send": ["dispatch", "payload", "target"],
    "session_respond": ["command_id", "payload"],
    "session_delete": ["session_id"],
    "session_get_events": ["session_id"],
    "session_mint_join_token": ["session_id"],
    "session_mint_supervisor_token": ["session_id"],
    "session_list_supervisor_tokens": ["session_id"],
    "session_revoke_supervisor_token": ["session_id", "token_id"],
    "session_post_order": ["kind", "session_id", "target"],
    "session_remove_participant": ["participant_id", "session_id"],
    "session_reply_to_note": ["message", "note_id"],
    "session_set_coordinator": ["participant_id", "session_id"],
    "agents_discover": ["session_id"],
    "agents_launch": ["session_id", "task"],
    "agents_launch_status": ["launch_id", "session_id"],
    "account_me": [],
    "account_tokens": [],
    "account_token_create": ["label"],
    "account_token_revoke": ["token_id"],
    "admin_accounts": [],
    "admin_account": ["account_id"],
    "admin_token_create": ["account_id", "label"],
    "admin_token_revoke": ["account_id", "token_id"],
    "account_token_networks": ["token_id"],
    "account_approvals": [],
    "account_approve": ["approval_id"],
    "account_deny": ["approval_id"],
    "admin_token_networks": ["account_id", "token_id"],
    "admin_approvals": ["account_id"],
    "admin_approve": ["account_id", "approval_id"],
    "admin_deny": ["account_id", "approval_id"],
    "admin_device_logins": [],
    "admin_device_login_approve": ["account_id", "user_code"],
    "admin_device_login_deny": ["user_code"],
    "machines_list": [],
    "machine_get": ["key"],
    "definition_deploy": ["definition", "definition_id", "key"],
    "definition_remove": ["definition_id", "key"],
    "machine_forget": ["key"],
    "composition_start": ["definition"],
    "composition_get": ["composition_id"],
    "composition_list": [],
    "composition_report_deliver": ["composition_id", "session_id"],
    "composition_report_get": ["composition_id"],
    "composition_close": ["composition_id"],
    "definition_template": ["name", "workdir"],
    "composition_extend": ["add_s", "composition_id"],
    "composition_update": ["composition_id"],
    "composition_pause": ["composition_id"],
    "composition_resume": ["composition_id"],
    "composition_ask": ["composition_id", "text"],
    "composition_answer": ["composition_id", "question_id"],
    "composition_alert": ["composition_id", "level", "text"],
    "approval_request": ["description", "session_id", "type"],
    "approval_wait": ["request_id", "session_id"],
    "approval_list": ["session_id"],
    "approval_decide": ["decision", "request_id", "session_id"],
    "approval_mode": ["launch_id", "mode", "session_id"],
    "composition_member_stop": ["composition_id", "launch_id"],
    "composition_member_restart": ["composition_id", "launch_id"],
    "composition_member_replace": ["composition_id", "launch_id", "launcher_key", "profile_id"],
    "composition_order": ["composition_id", "kind", "target"],
    "remote_session_list": [],
    "remote_session_send": ["text", "to"],
    "remote_session_rename": ["new_id", "remote_session_id"],
    "remote_session_transcript": ["remote_session_id"],
    "remote_session_permissions": ["remote_session_id"],
    "remote_session_permission_answer": ["decision", "remote_session_id", "request_id"],
    "machine_browse": ["key"],
    "machine_processes": ["key"],
}

# String parameters with a closed set of values.
ENUMS = {
    ("session_send", "dispatch"): {"specific", "all", "any"},
    ("session_join", "delivery_mode"): {"push", "pull"},
    ("session_respond", "status"): {"ok", "error"},
    ("session_get_events", "order"): {"asc", "desc"},
    ("session_post_order", "kind"): {"note", "halt", "continue", "redirect", "undo"},
}

MIN_CHARS = 15


@pytest.fixture(scope="module")
def schemas() -> dict[str, dict[str, Any]]:
    mcp = _build_fastmcp(MagicMock(), HandleRegistry())
    return {t.name: t.input_schema for t in asyncio.run(mcp.list_tools())}


def _props(schema: dict[str, Any]) -> dict[str, Any]:
    return schema.get("properties", {})  # type: ignore[no-any-return]


def test_every_parameter_is_described(schemas: dict[str, dict[str, Any]]) -> None:
    missing = [
        f"{tool}.{name}"
        for tool, schema in sorted(schemas.items())
        for name, prop in _props(schema).items()
        if not str(prop.get("description", "")).strip()
    ]
    assert missing == [], f"{len(missing)} parameters with no description: {missing}"


def test_every_description_says_something(schemas: dict[str, dict[str, Any]]) -> None:
    thin = [
        f"{tool}.{name}"
        for tool, schema in sorted(schemas.items())
        for name, prop in _props(schema).items()
        if 0 < len(str(prop.get("description", "")).strip()) < MIN_CHARS
    ]
    assert thin == [], f"descriptions too thin to help: {thin}"


@pytest.mark.parametrize(("key", "values"), sorted(ENUMS.items()))
def test_closed_string_parameters_are_real_enums(
    key: tuple[str, str], values: set[str], schemas: dict[str, dict[str, Any]]
) -> None:
    tool, name = key
    prop = _props(schemas[tool])[name]
    found: set[str] = set(prop.get("enum", []))
    for branch in prop.get("anyOf", []):
        found |= set(branch.get("enum", []))
    assert found == values, f"{tool}.{name} enum is {sorted(found)}, want {sorted(values)}"


@pytest.mark.parametrize("tool", sorted(REQUIRED))
def test_required_parameters_did_not_change(
    tool: str, schemas: dict[str, dict[str, Any]]
) -> None:
    assert sorted(schemas[tool].get("required", [])) == REQUIRED[tool]


def test_no_tool_was_lost(schemas: dict[str, dict[str, Any]]) -> None:
    assert sorted(schemas) == sorted(REQUIRED)
