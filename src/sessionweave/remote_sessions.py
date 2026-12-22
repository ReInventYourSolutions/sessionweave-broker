"""Remote sessions: a runtime plugin (Claude Code, opencode, pi) registers a
conversation under an ``rs-`` ID, mirrors its transcript, receives messages
(from the owner's Cockpit or from a peer remote session of the same account)
and relays permission prompts.

Each remote session is bound to a broker session of its own, owned by the
account, whose only participant is the plugin (joined as the creator
participant, pull mode). Messages travel as ``remote.message`` session events
to that participant; the plugin holds the participant events WebSocket, and
"online" means exactly that. A plugin disconnected for more than
``SW_REMOTE_OFFLINE_GRACE_S`` (120 s) ends its remote session and frees the ID.

RAM only, like approvals: a broker restart forgets every remote session and
every reclaim token. The plugin registers again, sending its previous ID as
``name`` together with its ``reclaim_token``: the ID is granted when nobody
holds it (an ID taken meanwhile gives a new one). The ``reclaim_token`` alone
gets the same ID back for an hour (``KEEP_RECLAIM_MS``) while the broker runs;
a reclaim keeps the transcript and its ``seq``, so an open Cockpit chat goes on.

Fail closed: an unknown, foreign, ended or never-used ID is always the same
``remote_session_not_found``, for owners and peers alike, so nothing leaks.
A peer message (origin ``peer``) never counts as the owner.
"""
from __future__ import annotations

import asyncio
import collections
import contextlib
import logging
import re
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from sessionweave.access import hash_token
from sessionweave.approvals import redact_secrets
from sessionweave.config import RemoteSessionSettings
from sessionweave.errors import ErrorCode, ToolError

if TYPE_CHECKING:
    from sessionweave.registry import SessionRegistry

log = logging.getLogger(__name__)

RUNTIMES = ("claude", "opencode", "pi")
ROLES = ("user", "assistant", "tool", "note")
MESSAGE_MAX_BYTES = 16 * 1024
ENTRY_MAX_BYTES = 8 * 1024
RING_SIZE = 500
ENTRIES_PER_POST_MAX = 50
MESSAGES_PER_MIN = 30
TRANSCRIPT_POSTS_PER_MIN = 120
RATE_WINDOW_MS = 60_000
MAX_PER_ACCOUNT = 50
WAIT_MAX_S = 30.0
PENDING_PERMISSIONS_MAX = 20
SENT_TEXT_MAX_CHARS = 1000
KEEP_RECLAIM_MS = 3_600_000
RECLAIM_MAX = 5000
LABEL_MAX_CHARS = 80
TOOL_MAX_CHARS = 200
SUMMARY_MAX_CHARS = 2000
ID_PREFIX = "rs-"

_BODY_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$")
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

TOKEN_CHECK_MS = 30_000

EmitAccountEvent = Callable[[str, str, dict[str, Any]], Awaitable[None]]


def _not_found(what: str = "remote session") -> ToolError:
    return ToolError(ErrorCode.REMOTE_SESSION_NOT_FOUND, f"no such {what}")


def _revoked_during_registration() -> ToolError:
    return ToolError(
        ErrorCode.INVALID_ACCOUNT_TOKEN,
        "the account token is no longer valid (revoked, expired or its account was "
        "disabled) since this registration started")


def _ended_during_registration() -> ToolError:
    return ToolError(ErrorCode.REMOTE_SESSION_NOT_FOUND,
                     "this remote session was ended while it was registering")


def _invalid(message: str) -> ToolError:
    return ToolError(ErrorCode.INVALID_REQUEST, message)


@dataclass(frozen=True)
class RemotePrincipal:
    """Who calls: the owner ``account`` (an account token) or the ``plugin`` of
    one remote session (its participant token; ``session_id`` is its broker
    session)."""

    role: Literal["account", "plugin"]
    account_id: str
    session_id: str | None = None
    # The account token that made the call (None when unknown, e.g. tests).
    token_id: str | None = None
    # The calling account token has the remote_owner capability (the Cockpit's).
    remote_owner: bool = False


@dataclass
class _Permission:
    request_id: str
    tool: str
    summary: str
    created_at_ms: int
    status: str = "pending"  # pending, answered or expired
    decision: str | None = None
    source: str | None = None
    answered_at_ms: int | None = None

    def public(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id, "tool": self.tool, "summary": self.summary,
            "status": self.status, "decision": self.decision, "source": self.source,
            "created_at_ms": self.created_at_ms, "answered_at_ms": self.answered_at_ms,
        }


@dataclass
class _Remote:
    account_id: str
    rsid: str
    session_id: str
    participant_id: str
    token_hash: bytes
    reclaim_hash: bytes
    runtime: str
    agent_label: str
    machine: str
    inbound: bool
    permissions: bool
    created_at_ms: int
    last_seen_ms: int
    # The account token that registered this remote session: it controls this
    # session (rename, end, transcript, permission list) but may not answer
    # permission prompts (an agent's own token is not the owner's).
    registered_by: str | None = None
    seq: int = 0
    ring: collections.deque[dict[str, Any]] = field(
        default_factory=lambda: collections.deque(maxlen=RING_SIZE))
    waiters: list[asyncio.Future[None]] = field(default_factory=list)
    asked: dict[str, _Permission] = field(default_factory=dict)
    posted: collections.deque[int] = field(default_factory=collections.deque)


@dataclass
class _Reclaim:
    account_id: str
    rsid: str
    expires_ms: int | None = None  # None while the remote session is active


def _clean_text(raw: Any, name: str, limit_chars: int, *, required: bool = True) -> str:
    if not isinstance(raw, str):
        raise _invalid(f"{name} must be text")
    text = _CONTROL_RE.sub("?", raw).strip()
    if required and not text:
        raise _invalid(f"{name} must not be empty")
    if len(text) > limit_chars:
        raise _invalid(f"{name} must be at most {limit_chars} characters")
    return redact_secrets(text)


def _truncate(text: str, limit_bytes: int) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= limit_bytes:
        return text
    cut = raw[: limit_bytes - len("…".encode())].decode("utf-8", "ignore")
    return cut + "…"


def normalize_id(raw: Any) -> str:
    """``rs-<name>`` from a name or an ID (lower-cased, never prefixed twice)."""
    if not isinstance(raw, str):
        raise ToolError(ErrorCode.REMOTE_SESSION_ID_INVALID, "the name must be text")
    name = raw.strip().lower()
    if name.startswith(ID_PREFIX):
        name = name[len(ID_PREFIX):]
    if not _BODY_RE.fullmatch(name):
        raise ToolError(
            ErrorCode.REMOTE_SESSION_ID_INVALID,
            "a remote session name is 1-32 characters of a-z, 0-9 and -,"
            " starting and ending with a letter or digit",
        )
    return ID_PREFIX + name


class RemoteSessionManager:
    """The remote sessions of this broker (RAM only)."""

    def __init__(
        self,
        registry: SessionRegistry,
        emit_account_event: EmitAccountEvent,
        settings: RemoteSessionSettings,
        clock_ms: Callable[[], int],
    ) -> None:
        self._registry = registry
        self._emit_account = emit_account_event
        self.settings = settings
        self.clock_ms = clock_ms
        self._by_id: dict[tuple[str, str], _Remote] = {}
        self._by_token: dict[bytes, _Remote] = {}
        self._reclaim: dict[bytes, _Reclaim] = {}
        # Send times (ms) per sender: ("account", id) or ("rs", session_id).
        self._sent: dict[tuple[str, str], collections.deque[int]] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._sweeper: asyncio.Task[None] | None = None
        # ``(account_id, token_id) -> still usable`` (not revoked, not expired, account
        # active); set by ToolDeps. None: tokens are not checked (unit tests).
        self.token_check: Callable[[str, str], Awaitable[bool]] | None = None
        self._last_token_check_ms = 0

    # --- authentication helpers (used by the REST layer) ---

    def plugin_principal(self, token: str | None) -> RemotePrincipal | None:
        """The plugin a participant token belongs to, else None (no side effect)."""
        if not token:
            return None
        rec = self._by_token.get(hash_token(token))
        if rec is None:
            return None
        return RemotePrincipal("plugin", rec.account_id, rec.session_id)

    def rsid_of(self, principal: RemotePrincipal) -> str | None:
        """The current remote session ID of a plugin principal."""
        for rec in self._by_id.values():
            if rec.session_id == principal.session_id:
                return rec.rsid
        return None

    # --- registry ---

    async def register(
        self, account_id: str, body: dict[str, Any], *, token_id: str | None = None
    ) -> dict[str, Any]:
        runtime = body.get("runtime")
        if runtime not in RUNTIMES:
            raise _invalid(f"runtime must be one of {list(RUNTIMES)}")
        label = _clean_text(body.get("agent_label"), "agent_label", LABEL_MAX_CHARS)
        machine = _clean_text(body.get("machine", ""), "machine", LABEL_MAX_CHARS,
                              required=False)
        inbound, permissions = body.get("inbound", False), body.get("permissions", False)
        if not isinstance(inbound, bool) or not isinstance(permissions, bool):
            raise _invalid("inbound and permissions must be true or false")
        name = body.get("name")
        reclaim_token = body.get("reclaim_token")
        if reclaim_token is not None and not isinstance(reclaim_token, str):
            raise _invalid("reclaim_token must be text")
        wanted = None if name is None else normalize_id(name)
        now = self.clock_ms()
        self._prune_reclaim(now)

        # Synchronous from the checks to the insert (no await in between):
        # concurrent registrations cannot take the same ID or overshoot the limit.
        reclaimed: _Remote | None = None
        rsid: str | None = None
        reclaim_hash = hash_token(reclaim_token) if reclaim_token else None
        entry = self._reclaim.get(reclaim_hash) if reclaim_hash is not None else None
        if entry is not None and entry.account_id == account_id:
            holder = self._by_id.get((account_id, entry.rsid))
            if holder is None:
                rsid = entry.rsid
            elif holder.reclaim_hash == reclaim_hash:
                reclaimed, rsid = holder, entry.rsid  # the same plugin, back early
            else:
                wanted = None  # taken by another: a new ID
        if rsid is None:
            rsid = wanted
            if reclaim_hash is not None and entry is None \
                    and rsid is not None and (account_id, rsid) in self._by_id:
                # A plugin that lost its token (broker restart, over an hour) asks
                # for its previous ID: taken meanwhile means a new one, not an error.
                rsid = None
        if rsid is not None and reclaimed is None and (account_id, rsid) in self._by_id:
            raise ToolError(ErrorCode.REMOTE_SESSION_ID_TAKEN,
                            f"{rsid} is already used by an active remote session")
        active = sum(1 for k in self._by_id if k[0] == account_id) - (1 if reclaimed else 0)
        if active >= MAX_PER_ACCOUNT:
            raise ToolError(
                ErrorCode.REMOTE_SESSION_LIMIT,
                f"at most {MAX_PER_ACCOUNT} active remote sessions per account")
        if rsid is None:
            rsid = self._auto_id(account_id)
        if reclaimed is not None:
            return await self._rebind(reclaimed, runtime, label, machine, inbound,
                                      permissions, now, token_id)
        return await self._create(account_id, rsid, runtime, label, machine,
                                  inbound, permissions, now, token_id)

    async def _usable(self, account_id: str, token_id: str | None) -> bool:
        if self.token_check is None or token_id is None:
            return True
        try:
            return await self.token_check(account_id, token_id)
        except Exception:
            log.exception("could not check the registering token")
            return True

    def _session_overrides(self) -> dict[str, Any]:
        """The broker session must outlive the remote grace: its generic
        participant grace would otherwise evict the plugin first."""
        want = self.settings.offline_grace_s + 60
        bounds = self._registry._defaults.bounds
        return {"offline_grace_seconds": min(max(want, bounds.offline_grace_seconds_min),
                                              bounds.offline_grace_seconds_max)}

    async def _open_session(
        self, account_id: str, rsid: str, runtime: str, label: str
    ) -> tuple[str, str, str]:
        """A broker session of the account with the plugin as its only
        participant: ``(session_id, participant_id, participant_token)``."""
        sid, *_ = await self._registry.create(
            self._session_overrides(),
            purpose={"title": f"remote session {rsid}", "kind": "remote"},
            owner_account_id=account_id)
        try:
            sess = await self._registry.get_or_raise(sid)
            sess.remote_backed = True
            from sessionweave.http_api import HTTPParticipantHandle

            handle = HTTPParticipantHandle()
            p = await sess.join(
                handle, role="remote", objective=label, capabilities=[],
                metadata={"remote_session": True, "runtime": runtime},
                delivery_mode="pull")
            self._registry.connections.unbind(handle)
            token, p.issued_token = p.issued_token, None
            assert token is not None
        except BaseException:
            with contextlib.suppress(Exception):
                await self._registry.end_session(sid, "remote_session_register_failed")
            raise
        return sid, p.participant_id, token

    async def _create(
        self, account_id: str, rsid: str, runtime: str, label: str, machine: str,
        inbound: bool, permissions: bool, now: int, token_id: str | None = None,
    ) -> dict[str, Any]:
        # Reserve the ID before the first await.
        reclaim_token = secrets.token_urlsafe(24)
        reclaim_hash = hash_token(reclaim_token)
        placeholder = _Remote(
            account_id, rsid, "", "", b"", reclaim_hash, runtime, label, machine,
            inbound, permissions, now, now, token_id)
        self._by_id[(account_id, rsid)] = placeholder
        try:
            sid, participant_id, token = await self._open_session(
                account_id, rsid, runtime, label)
        except BaseException:
            if self._by_id.get((account_id, rsid)) is placeholder:  # not another's
                del self._by_id[(account_id, rsid)]
            raise
        # The session may have been ended (owner, revoke, disable) while it opened.
        # The await is before the check; no await from the check to the inserts.
        usable = await self._usable(account_id, token_id)
        if self._by_id.get((account_id, rsid)) is not placeholder or not usable:
            with contextlib.suppress(Exception):
                await self._registry.end_session(sid, "remote_session_register_failed")
            if self._by_id.get((account_id, rsid)) is placeholder:
                del self._by_id[(account_id, rsid)]
            raise _revoked_during_registration() if not usable \
                else _ended_during_registration()
        placeholder.session_id = sid
        placeholder.participant_id = participant_id
        placeholder.token_hash = hash_token(token)
        self._by_token[placeholder.token_hash] = placeholder
        self._reclaim[reclaim_hash] = _Reclaim(account_id, rsid)
        self._ensure_sweeper()
        await self._emit(account_id, "remote_session.started", self._event_data(placeholder))
        await self._confirm_token(placeholder, sid, token_id)
        return {
            "remote_session_id": rsid, "session_id": sid,
            "participant_id": participant_id, "participant_token": token,
            "reclaim_token": reclaim_token,
        }

    async def _confirm_token(self, rec: _Remote, sid: str, token_id: str | None) -> None:
        """After the record is bound to ``token_id``: check the token once more. A revoke
        before this sees it; one after is matched by ``end_for_token`` (the record now
        carries the token). Nothing is returned to a revoked token."""
        usable = await self._usable(rec.account_id, token_id)
        gone = self._by_id.get((rec.account_id, rec.rsid)) is not rec or rec.session_id != sid
        if not usable or gone:
            if rec.session_id == sid:
                await self._end(rec, "token_revoked" if not usable else "ended_by_owner")
            raise _revoked_during_registration() if not usable \
                else _ended_during_registration()

    async def _rebind(
        self, rec: _Remote, runtime: str, label: str, machine: str, inbound: bool,
        permissions: bool, now: int, token_id: str | None,
    ) -> dict[str, Any]:
        """The same plugin registers again with its reclaim token while its old
        registration is still active (Claude ``--resume``, an opencode or pi
        restart). The record stays in place the whole time: the ID never answers
        404, and the transcript, its ``seq`` and the Cockpit's long-polls carry
        on. Only the broker session, the tokens and the plugin's fields change."""
        key = (rec.account_id, rec.rsid)
        old_sid, old_token_hash, old_reclaim = rec.session_id, rec.token_hash, rec.reclaim_hash
        old_data = self._event_data(rec)
        sid, participant_id, token = await self._open_session(
            rec.account_id, rec.rsid, runtime, label)
        # The new token is checked before the swap too, so a revoked request never
        # ends the old, healthy session. No await from the check to the swap below.
        usable = await self._usable(rec.account_id, token_id)
        if not usable:
            with contextlib.suppress(Exception):
                await self._registry.end_session(sid, "remote_session_register_failed")
            raise _revoked_during_registration()
        if self._by_id.get(key) is not rec or rec.session_id != old_sid:
            with contextlib.suppress(Exception):
                await self._registry.end_session(sid, "remote_session_register_failed")
            raise ToolError(ErrorCode.REMOTE_SESSION_ID_TAKEN,
                            f"{rec.rsid} was just taken")
        # Synchronous swap: no await until the record is consistent again.
        reclaim_token = secrets.token_urlsafe(24)
        reclaim_hash = hash_token(reclaim_token)
        self._by_token.pop(old_token_hash, None)
        self._reclaim.pop(old_reclaim, None)
        self._sent.pop(("rs", old_sid), None)
        rec.session_id, rec.participant_id = sid, participant_id
        rec.token_hash, rec.reclaim_hash = hash_token(token), reclaim_hash
        rec.runtime, rec.agent_label, rec.machine = runtime, label, machine
        rec.inbound, rec.permissions = inbound, permissions
        rec.created_at_ms = rec.last_seen_ms = now
        rec.registered_by = token_id
        rec.asked.clear()  # the earlier conversation's prompts can no longer be answered
        rec.posted.clear()
        self._by_token[rec.token_hash] = rec
        self._reclaim[reclaim_hash] = _Reclaim(rec.account_id, rec.rsid)
        try:
            await self._registry.end_session(old_sid, "remote_session_reclaimed")
        except Exception:
            log.exception("could not end the session of remote session %s", rec.rsid)
        await self._emit(rec.account_id, "remote_session.ended",
                         {**old_data, "reason": "reclaimed"})
        await self._emit(rec.account_id, "remote_session.started", self._event_data(rec))
        await self._confirm_token(rec, sid, token_id)
        return {
            "remote_session_id": rec.rsid, "session_id": sid,
            "participant_id": participant_id, "participant_token": token,
            "reclaim_token": reclaim_token,
        }

    def _auto_id(self, account_id: str) -> str:
        for _ in range(100):
            rsid = ID_PREFIX + secrets.token_hex(2)
            if (account_id, rsid) not in self._by_id:
                return rsid
        raise ToolError(ErrorCode.REMOTE_SESSION_LIMIT,  # pragma: no cover - 65k IDs
                        "could not find a free remote session ID")

    def registrant_of(self, session_id: str) -> str | None:
        """The account token that registered the remote session backed by the
        broker session ``session_id`` (None: unknown, ended, or lost in a restart)."""
        for rec in self._by_id.values():
            if rec.session_id == session_id:
                return rec.registered_by
        return None

    def controls_session(
        self, session_id: str, *, token_id: str | None, remote_owner: bool
    ) -> bool:
        return remote_owner or (
            token_id is not None and self.registrant_of(session_id) == token_id)

    def list_for(
        self, account_id: str, principal: RemotePrincipal | None = None
    ) -> list[dict[str, Any]]:
        """The account's remote sessions. With ``principal`` (an account token), the
        internal ``session_id`` is left out of the entries it does not control."""
        out = [self._entry(r, principal) for r in self._by_id.values()
               if r.account_id == account_id and r.session_id]
        out.sort(key=lambda e: (e["created_at_ms"], e["remote_session_id"]))
        return out

    def _authorize(self, principal: RemotePrincipal, rec: _Remote, action: str) -> None:
        """An account token may ``action`` a remote session only with the
        remote_owner capability (the Cockpit's) or when it registered that very
        session (``registered_by``). Else ``permission_forbidden`` with the fix.
        A plugin is checked by ``_lookup`` (its own session only)."""
        if principal.role != "account" or principal.remote_owner:
            return
        if principal.token_id is not None and rec.registered_by == principal.token_id:
            return
        raise ToolError(
            ErrorCode.PERMISSION_FORBIDDEN,
            f"this token may not {action} {rec.rsid}: a token with remote_owner (the "
            "Cockpit's) controls every remote session of the account; any other token "
            "controls only the sessions it registered itself. Use the Cockpit's "
            "token, or mint one with remote_owner=true (owner or relay admin). After "
            "a token rotation, restart or resume the agent so it registers again")

    async def rename(
        self, principal: RemotePrincipal, rsid: str, new_id: Any
    ) -> dict[str, Any]:
        account_id = principal.account_id
        rec = self._by_id.get((account_id, rsid))
        if rec is None or not rec.session_id:  # unknown, or still being created
            raise _not_found()
        self._authorize(principal, rec, "rename")
        target = normalize_id(new_id)
        if target == rec.rsid:
            return self._entry(rec)
        if (account_id, target) in self._by_id:
            raise ToolError(ErrorCode.REMOTE_SESSION_ID_TAKEN,
                            f"{target} is already used by an active remote session")
        old = rec.rsid
        del self._by_id[(account_id, old)]
        rec.rsid = target
        self._by_id[(account_id, target)] = rec
        entry = self._reclaim.get(rec.reclaim_hash)
        if entry is not None:
            entry.rsid = target
        await self._emit(account_id, "remote_session.renamed",
                         {**self._event_data(rec), "previous_id": old})
        sess = self._registry.get(rec.session_id)
        if sess is not None:
            with contextlib.suppress(Exception):
                await sess.update_purpose(
                    None, {"title": f"remote session {target}", "kind": "remote"})
            with contextlib.suppress(Exception):
                await sess.emit_event("remote.renamed", {"remote_session_id": target},
                                      [rec.participant_id])
        return self._entry(rec)

    async def end(self, principal: RemotePrincipal, rsid: str, *, reason: str) -> None:
        rec = self._lookup(principal, rsid)
        self._authorize(principal, rec, "end")
        await self._end(rec, reason)

    async def end_for_token(self, account_id: str, token_id: str, reason: str) -> int:
        """End the account's remote sessions that ``token_id`` registered (its token was
        revoked or expired): the plugin's credential dies at once."""
        recs = [r for r in list(self._by_id.values())
                if r.account_id == account_id and r.registered_by == token_id]
        for rec in recs:
            await self._end(rec, reason)
        return len(recs)

    async def end_for_account(self, account_id: str, reason: str) -> int:
        """End every remote session of the account (disabled or deleted)."""
        recs = [r for r in list(self._by_id.values()) if r.account_id == account_id]
        for rec in recs:
            await self._end(rec, reason)
        return len(recs)

    async def _end(self, rec: _Remote, reason: str) -> None:
        if self._by_id.get((rec.account_id, rec.rsid)) is not rec:
            return
        for q in rec.asked.values():  # nobody can answer them any more
            if q.status == "pending":
                q.status = "expired"
        del self._by_id[(rec.account_id, rec.rsid)]
        self._by_token.pop(rec.token_hash, None)
        self._sent.pop(("rs", rec.session_id), None)
        entry = self._reclaim.get(rec.reclaim_hash)
        if entry is not None:
            entry.rsid = rec.rsid
            entry.expires_ms = self.clock_ms() + KEEP_RECLAIM_MS
        self._wake(rec)
        try:
            await self._registry.end_session(rec.session_id, f"remote_session_{reason}")
        except Exception:
            log.exception("could not end the session of remote session %s", rec.rsid)
        await self._emit(rec.account_id, "remote_session.ended",
                         {**self._event_data(rec), "reason": reason})

    # --- transcript ---

    async def append_transcript(
        self, rsid: str, principal: RemotePrincipal, entries: Any
    ) -> int:
        rec = self._lookup(principal, rsid, plugin_only=True)
        if not isinstance(entries, list) or not entries:
            raise _invalid("entries must be a non-empty list")
        if len(entries) > ENTRIES_PER_POST_MAX:
            raise _invalid(f"at most {ENTRIES_PER_POST_MAX} entries per post")
        clean: list[tuple[str, str, int]] = []
        now = self.clock_ms()
        for e in entries:
            if not isinstance(e, dict):
                raise _invalid("each entry must be an object")
            role = e.get("role")
            if role not in ROLES:
                raise _invalid(f"role must be one of {list(ROLES)}")
            text = e.get("text")
            if not isinstance(text, str):
                raise _invalid("text must be text")
            ts = e.get("ts_ms", now)
            if isinstance(ts, bool) or not isinstance(ts, int):
                raise _invalid("ts_ms must be an integer")
            clean.append((role, self._store_text(text), ts))
        self._rate(rec.posted, now, TRANSCRIPT_POSTS_PER_MIN,
                   f"at most {TRANSCRIPT_POSTS_PER_MIN} transcript posts per minute")
        for role, text, ts in clean:
            self._append(rec, role, text, ts)
        return rec.seq

    @staticmethod
    def _store_text(text: str) -> str:
        return _truncate(redact_secrets(_CONTROL_RE.sub("?", text)), ENTRY_MAX_BYTES)

    def _append(self, rec: _Remote, role: str, text: str, ts: int,
                origin: str | None = None, sender: _Remote | None = None) -> None:
        rec.seq += 1
        item: dict[str, Any] = {"seq": rec.seq, "role": role, "text": text, "ts_ms": ts}
        if origin is not None:
            item["origin"] = origin
        if sender is not None:  # stored at send time: a later rename changes nothing
            item["from_rsid"] = sender.rsid
            item["from_label"] = sender.agent_label
        rec.ring.append(item)
        self._wake(rec)

    @staticmethod
    def _wake(rec: _Remote) -> None:
        waiters, rec.waiters = rec.waiters, []
        for fut in waiters:
            if not fut.done():
                fut.set_result(None)

    async def transcript(
        self, rsid: str, principal: RemotePrincipal, after: int, wait_s: float
    ) -> dict[str, Any]:
        rec = self._lookup(principal, rsid, account_only=True)
        self._authorize(principal, rec, "read the transcript of")
        wait = min(max(float(wait_s), 0.0), WAIT_MAX_S)

        def collect() -> dict[str, Any]:
            return {"entries": [dict(e) for e in rec.ring if e["seq"] > after],
                    "seq": rec.seq}

        out = collect()
        if not out["entries"] and wait > 0:
            fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            rec.waiters.append(fut)
            try:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(fut, wait)
            finally:
                if fut in rec.waiters:
                    rec.waiters.remove(fut)
            out = collect()
        return out

    # --- messages ---

    async def send(
        self, rsid: str, *, principal: RemotePrincipal, origin: str,
        from_rsid: str | None, text: Any,
    ) -> dict[str, Any]:
        """Deliver ``text`` to the remote session ``rsid`` of the caller's
        account. A ``remote_owner`` account token sends with origin ``cockpit``
        (``from_rsid`` optional: one of the account's own remote sessions); any
        other account token sends as ``peer`` and must name in ``from_rsid`` a
        remote session it registered itself; a plugin sends as ``peer`` from its
        own remote session. ``origin`` is what the caller asks for; for an
        account token it is decided here."""
        sender: _Remote | None = None
        if principal.role == "plugin":
            if origin != "peer":
                raise _not_found()
            sender = self._plugin_rec(principal)
            if sender is None or from_rsid != sender.rsid:
                raise _not_found()
        elif principal.remote_owner:
            origin = "cockpit"
            if from_rsid is not None:
                sender = self._by_id.get((principal.account_id, from_rsid)) \
                    if isinstance(from_rsid, str) else None
                if sender is None or not sender.session_id:
                    raise _not_found()
        else:
            # Owner authority comes only from a remote_owner token. Any other
            # account token (an agent's) sends as a peer, and only as one of
            # the remote sessions that this very token registered.
            origin = "peer"
            sender = self._by_id.get((principal.account_id, from_rsid)) \
                if isinstance(from_rsid, str) else None
            if (principal.token_id is None or sender is None or not sender.session_id
                    or sender.registered_by != principal.token_id):
                raise ToolError(
                    ErrorCode.PERMISSION_FORBIDDEN,
                    "this token may not send as the owner: a token with remote_owner (the "
                    "Cockpit's) controls every remote session of the account; any other "
                    "token can only message them as a peer. Pass `from` naming an active "
                    "remote session that this token registered itself (after a token "
                    "rotation, restart or resume the agent so it registers again)")
        if sender is not None and sender.rsid == rsid:
            raise _invalid(
                f"{rsid} is this session's own ID: a remote session cannot message itself; "
                "use the ID of another remote session")
        if not isinstance(text, str) or not text.strip():
            raise _invalid("text must be non-empty text")
        if len(text.encode("utf-8")) > MESSAGE_MAX_BYTES:
            raise ToolError(ErrorCode.PAYLOAD_TOO_LARGE,
                            f"text must be at most {MESSAGE_MAX_BYTES // 1024} KiB")
        key = ("rs", sender.session_id) if origin == "peer" and sender is not None \
            else ("account", principal.account_id)
        self._rate(self._sent.setdefault(key, collections.deque()), self.clock_ms(),
                   MESSAGES_PER_MIN, f"at most {MESSAGES_PER_MIN} messages per minute")
        target = self._by_id.get((principal.account_id, rsid))
        if target is None or not target.session_id:
            raise _not_found()
        if not target.inbound:
            raise ToolError(
                ErrorCode.REMOTE_SESSION_UNREACHABLE,
                f"{target.rsid} does not accept messages (registered outbound-only)")
        sess = self._registry.get(target.session_id)
        if sess is None or not sess.has_subscribers(target.participant_id):
            raise ToolError(
                ErrorCode.REMOTE_SESSION_UNREACHABLE,
                f"{target.rsid} is offline: its plugin is not connected right now")
        message_id = "msg_" + secrets.token_hex(8)
        data: dict[str, Any] = {"message_id": message_id, "origin": origin, "text": text}
        if sender is not None:
            data["from_rsid"] = sender.rsid
            data["from_label"] = sender.agent_label
        stored = self._store_text(text)
        # The firehose copy carries the redacted text, like the transcript.
        await sess.emit_event("remote.message", data, [target.participant_id],
                              mirror_payload={**data, "text": stored})
        self._append(target, "user", stored, self.clock_ms(), origin, sender)
        if sender is not None and sender is not target:
            self._append(sender, "note", f"[SessionWeave · sent to @{target.rsid}]",
                         self.clock_ms())
            if origin == "cockpit":
                await self._tell_sender(sender, target, message_id, stored)
        return {"message_id": message_id}

    async def _tell_sender(
        self, sender: _Remote, target: _Remote, message_id: str, stored: str
    ) -> None:
        """The owner wrote ``@rs-x`` in the sender's own chat: tell the sender's
        plugin (informational ``remote.sent``), so the conversation in the
        terminal shows what the Cockpit shows. Best effort."""
        sess = self._registry.get(sender.session_id)
        if sess is None:
            return
        text = stored if len(stored) <= SENT_TEXT_MAX_CHARS \
            else stored[:SENT_TEXT_MAX_CHARS - 1] + "…"
        try:
            await sess.emit_event(
                "remote.sent",
                {"message_id": message_id, "to": target.rsid,
                 "to_label": target.agent_label, "text": text},
                [sender.participant_id])
        except Exception:
            log.exception("could not deliver remote.sent")

    # --- permissions ---

    async def ask_permission(
        self, rsid: str, principal: RemotePrincipal, request_id: Any, tool: Any,
        summary: Any,
    ) -> dict[str, Any]:
        rec = self._lookup(principal, rsid, plugin_only=True)
        if not rec.permissions:
            raise _invalid("this remote session does not relay permission prompts")
        if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
            raise _invalid("request_id must be 1-64 characters of A-Z a-z 0-9 _ . : -")
        tool_name = _clean_text(tool, "tool", TOOL_MAX_CHARS)
        text = _clean_text(summary, "summary", SUMMARY_MAX_CHARS, required=False)
        if request_id in rec.asked:
            raise _invalid("this request_id was already used")
        self._expire_permissions(rec)
        pending = [q for q in rec.asked.values() if q.status == "pending"]
        if len(pending) >= PENDING_PERMISSIONS_MAX:
            # Never refuse a fresh prompt: the oldest one that nobody answered
            # in time makes room (its card says "expired").
            pending[0].status = "expired"
        if len(rec.asked) >= 200:  # drop the oldest answered ones
            for rid in [r for r, q in rec.asked.items() if q.status != "pending"][:100]:
                del rec.asked[rid]
        perm = _Permission(request_id, tool_name, text, self.clock_ms())
        rec.asked[request_id] = perm
        await self._emit(rec.account_id, "remote_session.permission",
                         {"remote_session_id": rec.rsid, "request_id": request_id,
                          "tool": tool_name})
        return perm.public()

    async def answer_permission(
        self, rsid: str, principal: RemotePrincipal, request_id: Any, decision: Any,
        source: Any,
    ) -> dict[str, Any]:
        rec = self._lookup(principal, rsid)
        if principal.role == "account" and not principal.remote_owner:
            raise ToolError(
                ErrorCode.PERMISSION_FORBIDDEN,
                "this token may not answer remote permission prompts: only a token with "
                "the remote_owner capability (the owner's, the Cockpit's) can; the "
                "owner or the relay admin mints one with remote_owner=true")
        if decision not in ("allow", "deny"):
            raise _invalid("decision must be allow or deny")
        expected = "cockpit" if principal.role == "account" else "terminal"
        if source not in (None, expected):
            raise _invalid(f"source must be {expected} for this caller")
        perm = rec.asked.get(request_id) if isinstance(request_id, str) else None
        if perm is None:
            raise _not_found("permission request")
        self._expire_permissions(rec)
        # No await from the check to the change: of two racing answers exactly
        # one wins, the other sees an answered request.
        if perm.status == "expired":
            raise ToolError(
                ErrorCode.PERMISSION_EXPIRED,
                "this permission request expired: the agent no longer waits for it")
        if perm.status != "pending":
            raise ToolError(ErrorCode.PERMISSION_ANSWERED,
                            "this permission request is already answered")
        perm.status, perm.decision, perm.source = "answered", decision, expected
        perm.answered_at_ms = self.clock_ms()
        if expected == "cockpit":
            sess = self._registry.get(rec.session_id)
            if sess is not None:
                try:
                    await sess.emit_event(
                        "remote.permission_answer",
                        {"request_id": request_id, "decision": decision},
                        [rec.participant_id])
                except Exception:
                    log.exception("could not deliver remote.permission_answer")
        return {"status": "answered", "decision": decision, "source": expected}

    def list_permissions(
        self, rsid: str, principal: RemotePrincipal, state: str = "pending"
    ) -> dict[str, Any]:
        rec = self._lookup(principal, rsid, account_only=True)
        self._authorize(principal, rec, "list the permissions of")
        if state not in ("pending", "all"):
            raise _invalid("state must be pending or all")
        self._expire_permissions(rec)
        perms = [q.public() for q in rec.asked.values()
                 if state == "all" or q.status == "pending"]
        return {"permissions": perms}

    def _expire_permissions(self, rec: _Remote) -> None:
        """Pending prompts older than the TTL become ``expired``: the agent has
        long stopped waiting, and an answer would not reach anything."""
        cutoff = self.clock_ms() - self.settings.permission_ttl_s * 1000
        for q in rec.asked.values():
            if q.status == "pending" and q.created_at_ms <= cutoff:
                q.status = "expired"

    # --- liveness ---

    def online(self, rec: _Remote) -> bool:
        sess = self._registry.get(rec.session_id)
        return sess is not None and sess.has_subscribers(rec.participant_id)

    async def sweep(self) -> None:
        """Refresh presence; end the remote sessions whose plugin has been
        offline for more than the grace, or whose broker session is gone."""
        now = self.clock_ms()
        grace_ms = self.settings.offline_grace_s * 1000
        await self._end_unusable_tokens(now)
        for rec in list(self._by_id.values()):
            if not rec.session_id:
                continue  # still being created
            self._expire_permissions(rec)
            sess = self._registry.get(rec.session_id)
            if sess is None:
                await self._end(rec, "session_gone")
            elif sess.has_subscribers(rec.participant_id):
                rec.last_seen_ms = now
                sess.bump_activity()  # a connected plugin keeps its session alive
            elif now - rec.last_seen_ms > grace_ms:
                await self._end(rec, "offline")

    async def _end_unusable_tokens(self, now: int) -> None:
        """Every TOKEN_CHECK_MS: end the remote sessions whose registering token expired
        (or was revoked or its account disabled by a path that did not end them)."""
        if self.token_check is None or now - self._last_token_check_ms < TOKEN_CHECK_MS:
            return
        self._last_token_check_ms = now
        seen: dict[tuple[str, str], bool] = {}
        for rec in list(self._by_id.values()):
            if not rec.session_id or rec.registered_by is None:
                continue
            key = (rec.account_id, rec.registered_by)
            if key not in seen:
                try:
                    seen[key] = await self.token_check(*key)
                except Exception:
                    log.exception("could not check the token of remote session %s", rec.rsid)
                    seen[key] = True
            if not seen[key]:
                await self._end(rec, "token_expired")

    def _ensure_sweeper(self) -> None:
        if self.settings.sweep_s <= 0 or (self._sweeper is not None and not self._sweeper.done()):
            return

        async def loop() -> None:
            while True:
                await asyncio.sleep(self.settings.sweep_s)
                try:
                    await self.sweep()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("remote session sweep failed")

        self._sweeper = asyncio.get_running_loop().create_task(loop())
        self._tasks.add(self._sweeper)
        self._sweeper.add_done_callback(self._tasks.discard)

    def cancel_timers(self) -> list[asyncio.Task[None]]:
        """Cancel the sweeper and background tasks (shutdown); returns them for
        the caller to await."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        for rec in self._by_id.values():
            self._wake(rec)
        return tasks

    # --- internals ---

    def _plugin_rec(self, principal: RemotePrincipal) -> _Remote | None:
        for rec in self._by_id.values():
            if rec.session_id == principal.session_id and rec.account_id == principal.account_id:
                return rec
        return None

    def _lookup(
        self, principal: RemotePrincipal, rsid: str, *, plugin_only: bool = False,
        account_only: bool = False,
    ) -> _Remote:
        """The caller's remote session ``rsid``, else ``remote_session_not_found``
        (the same for unknown, foreign, ended and other plugins' IDs)."""
        if (plugin_only and principal.role != "plugin") \
                or (account_only and principal.role != "account"):
            raise _not_found()
        rec = self._by_id.get((principal.account_id, rsid)) if isinstance(rsid, str) else None
        if rec is None or not rec.session_id \
                or (principal.role == "plugin" and rec.session_id != principal.session_id):
            raise _not_found()
        return rec

    @staticmethod
    def _rate(sent: collections.deque[int], now: int, limit: int, message: str) -> None:
        while sent and sent[0] <= now - RATE_WINDOW_MS:
            sent.popleft()
        if len(sent) >= limit:
            raise ToolError(ErrorCode.RATE_LIMITED, f"{message}: slow down")
        sent.append(now)

    def _prune_reclaim(self, now: int) -> None:
        for h in [h for h, e in self._reclaim.items()
                  if e.expires_ms is not None and e.expires_ms <= now]:
            del self._reclaim[h]
        if len(self._reclaim) > RECLAIM_MAX:
            for h in [h for h, e in self._reclaim.items() if e.expires_ms is not None]:
                del self._reclaim[h]

    def _entry(self, rec: _Remote, principal: RemotePrincipal | None = None) -> dict[str, Any]:
        sid: str | None = rec.session_id
        if principal is not None and principal.role == "account" \
                and not self.controls_session(
                    rec.session_id, token_id=principal.token_id,
                    remote_owner=principal.remote_owner):
            sid = None
        entry = {
            "remote_session_id": rec.rsid, "session_id": sid,
            "runtime": rec.runtime, "agent_label": rec.agent_label,
            "machine": rec.machine, "inbound": rec.inbound,
            "permissions": rec.permissions, "online": self.online(rec),
            "created_at_ms": rec.created_at_ms, "last_seen_ms": rec.last_seen_ms,
        }
        if sid is None:
            del entry["session_id"]
        return entry

    @staticmethod
    def _event_data(rec: _Remote) -> dict[str, Any]:
        # No internal session_id: account events reach every token of the account.
        return {"remote_session_id": rec.rsid,
                "runtime": rec.runtime, "machine": rec.machine}

    async def _emit(self, account_id: str, kind: str, data: dict[str, Any]) -> None:
        try:
            await self._emit_account(account_id, kind, data)
        except Exception:
            log.exception("could not record account event %s", kind)


__all__ = ["RemotePrincipal", "RemoteSessionManager", "normalize_id"]
