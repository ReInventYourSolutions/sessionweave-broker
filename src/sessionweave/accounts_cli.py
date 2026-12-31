"""``sessionweave-accounts``: broker accounts and their tokens over the REST API.

Two credentials, chosen by the command:

* admin commands (``create``, ``list``, ``show``, ``tokens``, ``token-create``,
  ...) need the relay admin token (``--admin-token`` or ``SW_ADMIN_TOKEN``);
  among them ``device-logins``, ``device-login-approve`` and ``device-login-deny``
  decide the machines that ask to be connected (the text a machine sent is printed
  with control characters escaped);
* ``me`` and the ``my-*`` commands act on the caller's own account and need one
  of its account tokens (``--token`` or ``SW_ACCOUNT_TOKEN``);
* the ``composition*`` commands drive composed sessions as their operator (the
  owner account's token): start, show, report, close, answer, extend, update,
  pause, resume, members and orders; ``definition-template`` needs no credential;
* the ``remote-*`` commands (``remote-sessions``, ``remote-send``, ``remote-rename``,
  ``remote-transcript``, ``remote-permissions``) list and drive your account's remote
  sessions with an account token: a ``--remote-owner`` token (the Cockpit's) controls
  every remote session of the account, any other token only the sessions it registered
  (it can still list the others and message them as a peer); agent-written text is
  printed with control characters escaped;
* the ``session-approv*`` / ``session-deny`` commands decide an agent's approval
  requests in one session (``session-approvals``, ``session-approve``,
  ``session-deny``, ``session-approval-mode``): ``--token`` (or SW_ACCOUNT_TOKEN)
  takes the owner account's token, the session's creator token or a supervisor
  token; ``--admin-token`` takes the relay admin token. Agent-written text is
  printed with control characters escaped.

Prints the broker's JSON answer; a non-2xx answer prints its message on stderr
and exits 1, and so does a success that is not the broker's JSON. A minted
token's plaintext is printed once, on stdout; no credential is ever echoed in an
error.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import sys
from typing import Any
from urllib.parse import quote, urlencode

import httpx

from sessionweave.accounts import TOKEN_PREFIX

DEFAULT_URL = "http://127.0.0.1:8765"  # the broker's default SW_PORT
POLICIES = ("any", "first_use", "approved_only")
# Commands that act on the caller's own account (account token).
COMPOSITION_COMMANDS = frozenset({
    "compositions", "composition-start", "composition-show", "composition-report",
    "composition-close", "composition-answer", "composition-extend", "composition-update",
    "composition-pause", "composition-resume", "composition-member", "composition-order",
})
# Decide approval requests of one session: any decider credential.
APPROVAL_COMMANDS = frozenset({
    "session-approvals", "session-approve", "session-deny", "session-approval-mode",
})
# Remote sessions of the account (Claude Code / opencode / pi conversations).
REMOTE_COMMANDS = frozenset({
    "remote-sessions", "remote-send", "remote-rename", "remote-transcript",
    "remote-permissions",
})
USER_COMMANDS = frozenset({
    "me", "my-tokens", "my-token-create", "my-token-revoke", "my-token-networks",
    "my-approvals", "my-approve", "my-deny",
}) | COMPOSITION_COMMANDS | REMOTE_COMMANDS
# Commands that need no credential.
PUBLIC_COMMANDS = frozenset({"definition-template"})
# The administrator's side of a machine's login.
DEVICE_LOGIN_COMMANDS = frozenset({
    "device-logins", "device-login-approve", "device-login-deny",
})
_ACCOUNT_ID_RE = re.compile(r"acc_[0-9a-f]{16}")


def _base_url(url: str) -> str:
    """SW_URL elsewhere is the MCP endpoint (``.../mcp``); the REST base is its parent."""
    url = url.rstrip("/")
    if url.endswith("/mcp"):
        url = url[: -len("/mcp")]
    return url.rstrip("/")


def _client(url: str, token: str) -> httpx.Client:
    # No token, no header: "Bearer " is not a legal value on the wire.
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return httpx.Client(base_url=url, headers=headers, timeout=30)


def _token_create_args(tc: argparse.ArgumentParser) -> None:
    tc.add_argument("--label", required=True)
    tc.add_argument("--expires-at", help="ISO 8601 expiry, e.g. 2030-01-01T00:00:00Z")
    tc.add_argument("--network-policy", choices=POLICIES,
                    help="network policy of the token (default any)")
    tc.add_argument("--network", action="append", metavar="CIDR",
                    help="approved network (CIDR or IP); repeatable")
    tc.add_argument("--revoke", metavar="TOKEN_ID",
                    help="after minting, revoke this token (replace it); checked first")
    tc.add_argument("--remote-owner", action="store_true",
                    help="make it the Cockpit's token: it controls every remote session of "
                         "the account (rename, end, transcript, permissions, answer "
                         "prompts, send as the owner); only the admin or a token that "
                         "has it can grant")


def _networks_args(tn: argparse.ArgumentParser) -> None:
    tn.add_argument("token_id")
    tn.add_argument("--policy", choices=POLICIES, help="new network policy")
    tn.add_argument("--network", action="append", metavar="CIDR",
                    help="replace the approved networks with these; repeatable")
    tn.add_argument("--no-networks", action="store_true",
                    help="replace the approved networks with an empty list")


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="sessionweave-accounts",
        description="Manage SessionWeave broker accounts (admin token) "
        "or your own account's tokens (account token).",
    )
    p.add_argument("--url", default=os.environ.get("SW_URL") or DEFAULT_URL,
                   help="broker base URL (env SW_URL, default %(default)s)")
    p.add_argument("--admin-token", default=os.environ.get("SW_ADMIN_TOKEN"),
                   help="relay admin token, for admin commands (env SW_ADMIN_TOKEN)")
    p.add_argument("--token", default=os.environ.get("SW_ACCOUNT_TOKEN"),
                   help="your account token, for 'me' and 'my-*' commands "
                   "(env SW_ACCOUNT_TOKEN)")
    sub = p.add_subparsers(dest="command", required=True)

    # ---- admin commands (relay admin token) ----
    c = sub.add_parser("create", help="[admin] create an account")
    c.add_argument("name")
    c.add_argument("--contact")
    c.add_argument("--pending", action="store_true", help="create it pending, not active")
    sub.add_parser("list", help="[admin] list accounts")
    for name, helptext in (
        ("show", "[admin] show an account and its tokens"),
        ("tokens", "[admin] list an account's tokens"),
        ("enable", "[admin] activate an account and lift its sessions' suspension"),
        ("disable", "[admin] disable an account and suspend its sessions"),
    ):
        sub.add_parser(name, help=helptext).add_argument("account_id")
    d = sub.add_parser("delete", help="[admin] delete an account and all its sessions")
    d.add_argument("account_id")
    d.add_argument("--yes", action="store_true", required=True,
                   help="confirm the irreversible delete")
    tc = sub.add_parser("token-create", help="[admin] mint an API token (shown once)")
    tc.add_argument("account_id")
    _token_create_args(tc)
    tn = sub.add_parser("token-networks", help="[admin] show or change a token's networks")
    tn.add_argument("account_id")
    _networks_args(tn)
    ap = sub.add_parser("approvals", help="[admin] list pending network approvals")
    ap.add_argument("account_id")
    ao = sub.add_parser("approve", help="[admin] approve a pending network approval")
    ao.add_argument("account_id")
    ao.add_argument("approval_id")
    ao.add_argument("--scope", choices=("ip", "network"), default="ip",
                    help="approve the exact IP or its network (/24, /64); default ip")
    de = sub.add_parser("deny", help="[admin] deny a pending network approval")
    de.add_argument("account_id")
    de.add_argument("approval_id")
    ev = sub.add_parser("events", help="[admin] read account events (all accounts, or one)")
    ev.add_argument("--account", help="only this account id")
    ev.add_argument("--after", type=int, help="only events after this event id")
    ev.add_argument("--wait", type=float, help="long-poll up to this many seconds (max 60)")
    tr = sub.add_parser("token-revoke", help="[admin] revoke an API token")
    tr.add_argument("account_id")
    tr.add_argument("token_id")
    sub.add_parser("device-logins", help="[admin] list the machines waiting to be approved")
    da = sub.add_parser("device-login-approve",
                        help="[admin] connect a waiting machine to an account")
    da.add_argument("code", help="the code the machine shows, XXXX-XXXX")
    da.add_argument("account", help="the account's id (acc_...) or its whole name")
    da.add_argument("--label", help="name the machine's token (default: the machine's own)")
    dd = sub.add_parser("device-login-deny", help="[admin] refuse a waiting machine")
    dd.add_argument("code", help="the code the machine shows, XXXX-XXXX")

    # ---- self-service commands (account token) ----
    sub.add_parser("me", help="[account] show your account and its tokens")
    sub.add_parser("my-tokens", help="[account] list your account's tokens")
    mc = sub.add_parser("my-token-create", help="[account] mint a token (shown once)")
    _token_create_args(mc)
    mr = sub.add_parser("my-token-revoke", help="[account] revoke one of your tokens")
    mr.add_argument("token_id")
    _networks_args(sub.add_parser(
        "my-token-networks", help="[account] show or change one of your tokens' networks"
    ))
    sub.add_parser("my-approvals", help="[account] list your pending network approvals")
    ma = sub.add_parser("my-approve", help="[account] approve a pending network approval")
    ma.add_argument("approval_id")
    ma.add_argument("--scope", choices=("ip", "network"), default="ip",
                    help="approve the exact IP or its network (/24, /64); default ip")
    md = sub.add_parser("my-deny", help="[account] deny a pending network approval")
    md.add_argument("approval_id")
    _composition_parsers(sub)
    _approval_parsers(sub)
    _remote_parsers(sub)
    return p


def _remote_parsers(sub: Any) -> None:
    """The remote-session commands (account token)."""
    sub.add_parser("remote-sessions", help="[account] list the account's remote sessions "
                                           "(any account token)")
    sd = sub.add_parser("remote-send", help="[account] send a message to a remote session "
                                            "(as the Cockpit with a "
                                            "--remote-owner token; any other token sends as a "
                                            "peer and needs --from)")
    sd.add_argument("rsid", help="the remote session ID, rs-<name>")
    sd.add_argument("text")
    sd.add_argument("--from", dest="from_rsid", metavar="RSID",
                    help="send on behalf of one of your own remote sessions "
                         "(required unless the token has remote_owner: it must "
                         "be one this token registered)")
    rn = sub.add_parser("remote-rename", help="[account] rename a remote session (a "
                                              "--remote-owner token, or the token that "
                                              "registered it)")
    rn.add_argument("rsid")
    rn.add_argument("new_id", help="the new name or ID (1-32 of a-z, 0-9, -)")
    pm = sub.add_parser("remote-permissions",
                        help="[account] list a remote session's permission prompts "
                             "(a --remote-owner token, or the token that registered it)")
    pm.add_argument("rsid")
    pm.add_argument("--all", action="store_true", help="also the answered ones")
    tr = sub.add_parser("remote-transcript", help="[account] read a remote session's "
                                                  "conversation mirror (a --remote-owner token, "
                                                  "or the token that registered it)")
    tr.add_argument("rsid")
    tr.add_argument("--after", type=int, default=0, metavar="N",
                    help="only entries with seq greater than N (default 0)")
    tr.add_argument("--wait", type=float, default=0, metavar="SECONDS",
                    help="long-poll up to 30 s for a new entry")


def _remote_request(args: argparse.Namespace) -> tuple[str, str, dict[str, Any] | None]:
    cmd = args.command
    if cmd == "remote-sessions":
        return "GET", "/v1/me/remote-sessions", None
    base = f"/v1/remote-sessions/{_q(args.rsid.strip().removeprefix('@').lower())}"
    if cmd == "remote-rename":
        return "PATCH", base, {"new_id": args.new_id}
    if cmd == "remote-permissions":
        return "GET", f"{base}/permissions?state={'all' if args.all else 'pending'}", None
    if cmd == "remote-transcript":
        return "GET", f"{base}/transcript?after={max(args.after, 0)}&wait={args.wait:g}", None
    body: dict[str, Any] = {"text": args.text}
    if args.from_rsid:
        body["from"] = args.from_rsid.strip().removeprefix("@").lower()
    return "POST", f"{base}/messages", body


def _approval_parsers(sub: Any) -> None:
    """The approval commands (a decider's credential, in one session)."""
    ls = sub.add_parser("session-approvals",
                        help="[decider] list a session's pending approval requests and "
                             "its agents' modes")
    ls.add_argument("session")
    ls.add_argument("--all", action="store_true",
                    help="also the decided ones the broker still keeps")
    for name, helptext in (("session-approve", "[decider] approve an agent's request"),
                           ("session-deny", "[decider] deny an agent's request")):
        d = sub.add_parser(name, help=helptext)
        d.add_argument("session")
        d.add_argument("request", help="the request id (agr_...)")
        d.add_argument("--reason", help="told to the agent, at most 500 characters")
    md = sub.add_parser("session-approval-mode",
                        help="[decider] switch a running agent's approval mode")
    md.add_argument("session")
    md.add_argument("launch", help="the running agent's launch id")
    md.add_argument("mode", choices=("definition", "auto", "always"))


def _composition_parsers(sub: Any) -> None:
    """The composed-session commands (account token: you are the operator)."""
    ls = sub.add_parser("compositions", help="[account] list your composed sessions")
    ls.add_argument("--state", choices=("live", "ended", "all"), default="live")
    st = sub.add_parser("composition-start",
                        help="[account] start a composed session from a definition JSON file")
    st.add_argument("file", help="JSON file with the definition (title, coordinator, team, "
                                 "goal, expected, end)")
    sh = sub.add_parser("composition-show", help="[account] show a composition")
    sh.add_argument("composition_id")
    sh.add_argument("--wait", type=float, help="long-poll up to this many seconds (max 30)")
    sh.add_argument("--since", type=int, help="with --wait: return once newer than this version")
    rp = sub.add_parser("composition-report",
                        help="[account] print the report (relayed from the coordinator's "
                             "machine)")
    rp.add_argument("composition_id")
    rp.add_argument("--out", help="write the report to this file instead of stdout")
    cl = sub.add_parser("composition-close", help="[account] close a composition")
    cl.add_argument("composition_id")
    cl.add_argument("--grace", type=int, metavar="S",
                    help="ask the coordinator for a partial report, end after S seconds")
    an = sub.add_parser("composition-answer", help="[account] answer the coordinator's question")
    an.add_argument("composition_id")
    an.add_argument("question_id")
    an.add_argument("--option", type=int, help="the index of the chosen option")
    an.add_argument("--text", help="a free-text answer")
    ex = sub.add_parser("composition-extend", help="[account] extend the time limit")
    ex.add_argument("composition_id")
    ex.add_argument("seconds", type=int)
    up = sub.add_parser("composition-update",
                        help="[account] change the goal, expected result or end condition")
    up.add_argument("composition_id")
    up.add_argument("--goal-file", help="file with the new goal")
    up.add_argument("--expected-file", help="file with the new expected result")
    up.add_argument("--end-mode", choices=("ends_by_itself", "stays_active"))
    up.add_argument("--time-limit", type=int, metavar="S", help="new time limit in seconds")
    up.add_argument("--no-time-limit", action="store_true", help="remove the time limit")
    up.add_argument("--grace", type=int, metavar="S", help="new grace period in seconds")
    for name, helptext in (("composition-pause", "[account] pause (halt everyone)"),
                           ("composition-resume", "[account] resume after a pause")):
        sub.add_parser(name, help=helptext).add_argument("composition_id")
    mb = sub.add_parser("composition-member",
                        help="[account] stop, restart or replace a team member")
    mb.add_argument("composition_id")
    mb.add_argument("launch_id", help="the member's launch id (or participant id)")
    mb.add_argument("action", choices=("stop", "restart", "replace"))
    mb.add_argument("--task-file", help="restart/replace: file with the new task")
    mb.add_argument("--launcher-key", help="replace: the machine's launcher key")
    mb.add_argument("--profile", help="replace: the agent's profile id")
    mb.add_argument("--reason", help="stop: why (told to the member, never stored)")
    od = sub.add_parser("composition-order", help="[account] order a team member or the team")
    od.add_argument("composition_id")
    od.add_argument("--kind", required=True, choices=("note", "redirect", "halt", "continue"))
    od.add_argument("--target", required=True, help="a launch id, a participant id or 'team'")
    od.add_argument("--message")
    dt = sub.add_parser("definition-template",
                        help="print an agent definition template (no credential)")
    dt.add_argument("name", choices=("coordinator",))
    dt.add_argument("--workdir", required=True)
    dt.add_argument("--runtime", choices=("claude", "opencode", "cline"))
    dt.add_argument("--model")
    dt.add_argument("--run-as", help="machine user (needed on a --root launcher running as root)")


def _q(value: str) -> str:
    return quote(value, safe="")


def _create_body(args: argparse.Namespace) -> dict[str, Any]:
    body: dict[str, Any] = {"label": args.label}
    if args.expires_at:
        body["expires_at"] = args.expires_at
    if args.network_policy:
        body["network_policy"] = args.network_policy
    if args.network:
        body["approved_networks"] = args.network
    if getattr(args, "remote_owner", False):
        body["remote_owner"] = True
    return body


def _networks_request(
    args: argparse.Namespace, url: str
) -> tuple[str, str, dict[str, Any] | None]:
    changes: dict[str, Any] = {}
    if args.policy:
        changes["network_policy"] = args.policy
    if args.network:
        changes["approved_networks"] = args.network
    elif args.no_networks:
        changes["approved_networks"] = []
    return ("PUT", url, changes) if changes else ("GET", url, None)


def _tokens_path(args: argparse.Namespace) -> str:
    """Collection path of the tokens a create/revoke command acts on."""
    if args.command in USER_COMMANDS:
        return "/v1/me/tokens"
    return f"/v1/accounts/{_q(args.account_id)}/tokens"


def _request(args: argparse.Namespace) -> tuple[str, str, dict[str, Any] | None]:
    cmd = args.command
    if cmd in APPROVAL_COMMANDS:
        return _approval_request(args)
    if cmd in USER_COMMANDS:
        return _user_request(args)
    if cmd == "create":
        body: dict[str, Any] = {"name": args.name}
        if args.contact is not None:
            body["contact"] = args.contact
        if args.pending:
            body["status"] = "pending"
        return "POST", "/v1/accounts", body
    if cmd == "device-logins":
        return "GET", "/v1/device-logins", None
    if cmd == "device-login-deny":
        return "POST", "/v1/device-logins/deny", {"user_code": args.code}
    if cmd == "list":
        return "GET", "/v1/accounts", None
    if cmd == "events":
        query = {
            k: v for k, v in (
                ("account_id", args.account), ("after", args.after), ("wait", args.wait)
            ) if v is not None
        }
        return "GET", "/v1/accounts/events" + (f"?{urlencode(query)}" if query else ""), None
    path = f"/v1/accounts/{_q(getattr(args, 'account_id', ''))}"
    if cmd in ("show", "tokens"):
        return "GET", path, None
    if cmd in ("enable", "disable"):
        return "PATCH", path, {"status": "active" if cmd == "enable" else "disabled"}
    if cmd == "delete":
        return "DELETE", path, None
    if cmd == "token-create":
        return "POST", f"{path}/tokens", _create_body(args)
    if cmd == "token-networks":
        return _networks_request(args, f"{path}/tokens/{_q(args.token_id)}/networks")
    if cmd == "approvals":
        return "GET", f"{path}/network-approvals", None
    if cmd in ("approve", "deny"):
        url = f"{path}/network-approvals/{_q(args.approval_id)}/{cmd}"
        return "POST", url, ({"scope": args.scope} if cmd == "approve" else None)
    return "DELETE", f"{path}/tokens/{_q(args.token_id)}", None  # token-revoke


def _read_text(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        return f.read()


def _composition_request(args: argparse.Namespace) -> tuple[str, str, dict[str, Any] | None]:
    cmd = args.command
    if cmd == "compositions":
        return "GET", f"/v1/me/compositions?{urlencode({'state': args.state})}", None
    if cmd == "composition-start":
        definition = json.loads(_read_text(args.file))
        return "POST", "/v1/compositions", {"definition": definition}
    base = f"/v1/compositions/{_q(args.composition_id)}"
    if cmd == "composition-show":
        query = {k: v for k, v in (("wait", args.wait), ("since", args.since)) if v is not None}
        return "GET", base + (f"?{urlencode(query)}" if query else ""), None
    if cmd == "composition-close":
        return "POST", f"{base}/close", ({"grace_s": args.grace} if args.grace else None)
    if cmd == "composition-answer":
        body: dict[str, Any] = {}
        if args.option is not None:
            body["option"] = args.option
        if args.text is not None:
            body["answer"] = args.text
        return "POST", f"{base}/questions/{_q(args.question_id)}/answer", body
    if cmd == "composition-extend":
        return "POST", f"{base}/extend", {"add_s": args.seconds}
    if cmd in ("composition-pause", "composition-resume"):
        return "POST", f"{base}/{cmd.removeprefix('composition-')}", None
    if cmd == "composition-member":
        body = {}
        if args.task_file:
            body["task"] = _read_text(args.task_file)
        if args.action == "replace":
            body["launcher_key"], body["profile_id"] = args.launcher_key, args.profile
        if args.action == "stop" and args.reason:
            body["reason"] = args.reason
        return "POST", f"{base}/members/{_q(args.launch_id)}/{args.action}", body
    if cmd == "composition-order":
        body = {"kind": args.kind, "target": args.target}
        if args.message is not None:
            body["message"] = args.message
        return "POST", f"{base}/orders", body
    return "GET", f"{base}/report", None  # composition-report


def _update_body(client: Any, args: argparse.Namespace) -> tuple[dict[str, Any] | None, str]:
    """The PATCH body of composition-update (the end condition is merged into
    the current one); (None, error) when the composition cannot be read."""
    body: dict[str, Any] = {}
    if args.goal_file:
        body["goal"] = _read_text(args.goal_file)
    if args.expected_file:
        body["expected"] = _read_text(args.expected_file)
    if args.end_mode or args.time_limit is not None or args.no_time_limit or args.grace:
        resp = client.request("GET", f"/v1/compositions/{_q(args.composition_id)}")
        if not resp.is_success:
            return None, _error_message(resp)
        try:
            end = dict(_json(resp)["definition"]["end"])
        except (KeyError, TypeError):
            raise _NotTheBrokerError(resp) from None
        if args.end_mode:
            end["mode"] = args.end_mode
        if args.no_time_limit:
            end["time_limit_s"] = None
        elif args.time_limit is not None:
            end["time_limit_s"] = args.time_limit
        if args.grace:
            end["grace_s"] = args.grace
        body["end"] = end
    return body, ""


def _approval_request(args: argparse.Namespace) -> tuple[str, str, dict[str, Any] | None]:
    cmd = args.command
    base = f"/v1/sessions/{_q(args.session)}"
    if cmd == "session-approvals":
        return "GET", f"{base}/approvals?state={'all' if args.all else 'pending'}", None
    if cmd == "session-approval-mode":
        return "PUT", f"{base}/launches/{_q(args.launch)}/approval-mode", {"mode": args.mode}
    body = {"reason": args.reason} if args.reason is not None else {}
    verb = "approve" if cmd == "session-approve" else "deny"
    return "POST", f"{base}/approvals/{_q(args.request)}/{verb}", body


def _user_request(args: argparse.Namespace) -> tuple[str, str, dict[str, Any] | None]:
    cmd = args.command
    if cmd in COMPOSITION_COMMANDS:
        return _composition_request(args)
    if cmd in REMOTE_COMMANDS:
        return _remote_request(args)
    if cmd == "me":
        return "GET", "/v1/me", None
    if cmd == "my-tokens":
        return "GET", "/v1/me/tokens", None
    if cmd == "my-token-create":
        return "POST", "/v1/me/tokens", _create_body(args)
    if cmd == "my-token-revoke":
        return "DELETE", f"/v1/me/tokens/{_q(args.token_id)}", None
    if cmd == "my-token-networks":
        return _networks_request(args, f"/v1/me/tokens/{_q(args.token_id)}/networks")
    if cmd == "my-approvals":
        return "GET", "/v1/me/network-approvals", None
    url = f"/v1/me/network-approvals/{_q(args.approval_id)}"
    if cmd == "my-approve":
        return "POST", f"{url}/approve", {"scope": args.scope}
    return "POST", f"{url}/deny", None  # my-deny


def _error_message(resp: httpx.Response) -> str:
    try:
        err = resp.json()["error"]
        return f"{err['message']} ({err['code']})"
    except Exception:
        return resp.text or f"HTTP {resp.status_code}"


def _credential(args: argparse.Namespace) -> tuple[str | None, str | None]:
    """(token, None) for the command's credential, or (None, error message).

    Messages name the flags and env vars, never a credential's value."""
    if args.command in PUBLIC_COMMANDS:
        return "", None
    if args.command in APPROVAL_COMMANDS:
        token = args.token or args.admin_token
        if not token:
            return None, ("a decider's credential is required: --token (SW_ACCOUNT_TOKEN) "
                          "with the owner account's token, the session's creator token or "
                          "a supervisor token, or --admin-token (SW_ADMIN_TOKEN)")
        return str(token), None
    if args.command in USER_COMMANDS:
        token = args.token
        if not token:
            if args.admin_token:
                return None, (
                    f"'{args.command}' acts on your own account and needs one of its "
                    "account tokens (--token or SW_ACCOUNT_TOKEN); the relay admin token "
                    "is not an account token (admins use 'show', 'tokens', 'token-create')"
                )
            return None, "an account token is required (--token or SW_ACCOUNT_TOKEN)"
        if not token.startswith(TOKEN_PREFIX):
            return None, (
                f"the value given with --token / SW_ACCOUNT_TOKEN is not an account token "
                f"(account tokens start with '{TOKEN_PREFIX}')"
            )
        return token, None
    token = args.admin_token
    if not token:
        if args.token:
            return None, (
                f"'{args.command}' is an admin command and needs the relay admin token "
                "(--admin-token or SW_ADMIN_TOKEN); an account token cannot administer "
                "accounts (use 'me' and the 'my-*' commands with it)"
            )
        return None, "an admin token is required (--admin-token or SW_ADMIN_TOKEN)"
    if token.startswith(TOKEN_PREFIX):
        return None, (
            "the value given with --admin-token / SW_ADMIN_TOKEN is an account token, "
            "not the relay admin token (use it with --token and the 'me' / 'my-*' commands)"
        )
    return token, None


class _NotTheBrokerError(Exception):
    """A success whose answer is not what the broker sends."""

    def __init__(self, resp: httpx.Response) -> None:
        super().__init__(resp.status_code)
        self.status = resp.status_code


def _json(resp: httpx.Response) -> dict[str, Any]:
    """The JSON object of a successful answer."""
    try:
        body = resp.json()
    except ValueError:
        raise _NotTheBrokerError(resp) from None
    if not isinstance(body, dict):
        raise _NotTheBrokerError(resp)
    return body


def _items(resp: httpx.Response, key: str) -> list[dict[str, Any]]:
    """The list of objects ``key`` of a successful answer."""
    items = _json(resp).get(key)
    if not isinstance(items, list) or not all(isinstance(i, dict) for i in items):
        raise _NotTheBrokerError(resp)
    return items


def _print_json(resp: httpx.Response) -> None:
    if resp.status_code != 204:
        print(json.dumps(_json(resp), indent=2))


def _check_revocable(client: Any, args: argparse.Namespace) -> str | None:
    """None when ``--revoke`` names a token of the account; else the error."""
    listing = "/v1/me/tokens" if args.command in USER_COMMANDS else (
        f"/v1/accounts/{_q(args.account_id)}"
    )
    resp = client.request("GET", listing)
    if not resp.is_success:
        return _error_message(resp)
    tokens = _items(resp, "tokens")
    if not any(t.get("token_id") == args.revoke for t in tokens):
        return "--revoke names no token of this account; nothing minted (token_not_found)"
    return None


def _create_and_replace(client: Any, args: argparse.Namespace) -> int:
    """Mint a token that replaces ``--revoke``. The minted plaintext is
    always printed, even when the revoke step fails.

    One call, so that a broker which revokes a token's descendants keeps the new
    one; an older broker that ignores ``revoke_token_id`` is asked to revoke."""
    problem = _check_revocable(client, args)
    if problem is not None:
        print(f"error: {problem}", file=sys.stderr)
        return 1
    method, path, body = _request(args)
    resp = client.request(method, path, json={**(body or {}), "revoke_token_id": args.revoke})
    if not resp.is_success:
        print(f"error: {_error_message(resp)}", file=sys.stderr)
        return 1
    minted = _json(resp)
    failed: str | None = None
    if "revoke_error" in minted:
        error = minted["revoke_error"]
        failed = terminal_safe(f"{error.get('code')}: {error.get('message')}"
                               if isinstance(error, dict) else str(error))
    elif "revoked_token_id" not in minted:
        revoked = client.request("DELETE", f"{_tokens_path(args)}/{_q(args.revoke)}")
        if revoked.is_success:
            minted["revoked_token_id"] = args.revoke
        else:
            failed = _error_message(revoked)
    print(json.dumps(minted, indent=2))
    if failed is not None:
        print(
            f"error: new token minted (above), but token {args.revoke} was not revoked: "
            f"{failed}; revoke it again",
            file=sys.stderr,
        )
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    args.url = _base_url(args.url)
    try:
        return _run(args)
    except _NotTheBrokerError as exc:
        print(terminal_safe(
            f"error: {args.url} did not answer as a broker does (HTTP {exc.status}): "
            "is SW_URL the broker?"), file=sys.stderr)
        return 1


def _run(args: argparse.Namespace) -> int:
    token, problem = _credential(args)
    if token is None:
        print(f"error: {problem}", file=sys.stderr)
        return 1
    if args.command == "definition-template":
        return _definition_template(args)
    replacing = args.command in ("token-create", "my-token-create") and args.revoke
    try:
        with _client(args.url, token) as client:
            if replacing:
                return _create_and_replace(client, args)
            if args.command == "device-login-approve":
                return _device_login_approve(client, args)
            if args.command == "composition-update":
                body, problem = _update_body(client, args)
                if body is None:
                    print(f"error: {problem}", file=sys.stderr)
                    return 1
                resp = client.request(
                    "PATCH", f"/v1/compositions/{_q(args.composition_id)}", json=body)
                return _finish(resp)
            try:
                method, path, body = _request(args)
            except (OSError, ValueError) as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
            resp = client.request(
                method, path, json=body,
                timeout=max(30.0, (getattr(args, "wait", None) or 0) + 10.0),
            )
    except httpx.HTTPError as exc:
        print(f"error: cannot reach {args.url}: {exc}", file=sys.stderr)
        return 1
    if args.command == "device-logins" and resp.is_success:
        _items(resp, "requests")
    if args.command in DEVICE_LOGIN_COMMANDS:
        return _finish_safely(resp)
    if not resp.is_success:
        print(f"error: {_error_message(resp)}", file=sys.stderr)
        return 1
    if args.command == "tokens":
        print(json.dumps({"tokens": _items(resp, "tokens")}, indent=2))
        return 0
    if args.command == "composition-report":
        if resp.headers.get("content-type", "").split(";")[0].strip() != "text/markdown":
            raise _NotTheBrokerError(resp)
        return _write_report(resp, args.out)
    if args.command in APPROVAL_COMMANDS or args.command in REMOTE_COMMANDS:
        print(terminal_safe(json.dumps(_json(resp), indent=2)))
        return 0
    _print_json(resp)
    return 0


def _device_login_approve(client: Any, args: argparse.Namespace) -> int:
    """Approve the machine of ``args.code`` for the account given by id or name,
    showing on stderr what is approved (stdout stays the broker's JSON answer)."""
    waiting = client.request("GET", "/v1/device-logins")
    if not waiting.is_success:
        return _finish_safely(waiting)
    code = args.code.upper().replace(" ", "").replace("-", "")
    request = next(
        (r for r in _items(waiting, "requests")
         if str(r.get("user_code")).replace("-", "") == code), None)
    if request is None:
        print(terminal_safe(
            f"error: no machine is waiting with the code {args.code}: it is wrong, expired "
            "or already used (see sessionweave-accounts device-logins)"), file=sys.stderr)
        return 1
    account_id: str = args.account
    if not _ACCOUNT_ID_RE.fullmatch(account_id):
        listing = client.request("GET", "/v1/accounts")
        if not listing.is_success:
            return _finish_safely(listing)
        # As the broker compares names (unique, ASCII case ignored).
        wanted = args.account.encode().lower()
        found = [a.get("account_id") for a in _items(listing, "accounts")
                 if str(a.get("name")).encode().lower() == wanted]
        if not found:
            print(terminal_safe(
                f"error: no account named {args.account}; create it first: "
                f"sessionweave-accounts create {shlex.quote(args.account)}"), file=sys.stderr)
            return 1
        account_id = str(found[0])
    # Quoted and escaped: a stranger wrote these, and they must stay on one line.
    shown = {key: "none" if request.get(key) is None else json.dumps(request[key])
             for key in ("hostname", "label", "ip", "account_name")}
    print(terminal_safe(
        f"approving: hostname {shown['hostname']}, label {shown['label']}, "
        f"address {shown['ip']}, asked for the account {shown['account_name']}"),
        file=sys.stderr)
    body = {"user_code": args.code, "account_id": account_id}
    if args.label is not None:
        body["label"] = args.label
    return _finish_safely(client.request("POST", "/v1/device-logins/approve", json=body))


def _finish_safely(resp: httpx.Response) -> int:
    """As ``_finish``, for answers that carry a stranger's text."""
    if not resp.is_success:
        print(terminal_safe(f"error: {_error_message(resp)}"), file=sys.stderr)
        return 1
    print(terminal_safe(json.dumps(_json(resp), indent=2)))
    return 0


def _finish(resp: httpx.Response) -> int:
    if not resp.is_success:
        print(f"error: {_error_message(resp)}", file=sys.stderr)
        return 1
    _print_json(resp)
    return 0


# C0 and C1 control characters other than newline and tab (ESC included): an
# agent-written report must not drive the operator's terminal.
_CONTROL_RE = re.compile("[\x00-\x08\x0b-\x1f\x7f-\x9f]")


def terminal_safe(text: str) -> str:
    """``text`` with control characters (except newline and tab) shown as
    ``\\xNN`` escapes, for printing agent-written text on a terminal."""
    return _CONTROL_RE.sub(lambda m: f"\\x{ord(m.group()):02x}", text)


def _write_report(resp: httpx.Response, out: str | None) -> int:
    """The report text only: raw bytes to ``out`` or to a stdout that is not a
    terminal; on a terminal, with its control characters escaped."""
    if out:
        with open(out, "wb") as f:
            f.write(resp.content)
        return 0
    if sys.stdout.isatty():
        sys.stdout.write(terminal_safe(resp.content.decode("utf-8", errors="replace")))
        sys.stdout.flush()
        return 0
    buffer = getattr(sys.stdout, "buffer", None)
    if buffer is not None:
        buffer.write(resp.content)
        buffer.flush()
    else:
        sys.stdout.write(resp.content.decode("utf-8", errors="replace"))
        sys.stdout.flush()
    return 0


def _definition_template(args: argparse.Namespace) -> int:
    query = {k: v for k, v in (("workdir", args.workdir), ("runtime", args.runtime),
                               ("model", args.model), ("run_as", args.run_as)) if v}
    try:
        with _client(args.url, "") as client:
            resp = client.request(
                "GET", f"/v1/definition-templates/{args.name}?{urlencode(query)}")
    except httpx.HTTPError as exc:
        print(f"error: cannot reach {args.url}: {exc}", file=sys.stderr)
        return 1
    return _finish(resp)


if __name__ == "__main__":
    raise SystemExit(main())
