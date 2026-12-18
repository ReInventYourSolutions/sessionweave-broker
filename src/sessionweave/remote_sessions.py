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

RAM only, like approvals: a broker restart forgets every remote session (the
plugin registers again, with its ``reclaim_token`` to get the same ID back).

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
KEEP_RECLAIM_MS = 3_600_000
RECLAIM_MAX = 5000
LABEL_MAX_CHARS = 80
TOOL_MAX_CHARS = 200
SUMMARY_MAX_CHARS = 2000
ID_PREFIX = "rs-"

_BODY_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$")
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

EmitAccountEvent = Callable[[str, str, dict[str, Any]], Awaitable[None]]


def _not_found(what: str = "remote session") -> ToolError:
    return ToolError(ErrorCode.REMOTE_SESSION_NOT_FOUND, f"no such {what}")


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


@dataclass
class _Permission:
    request_id: str
    tool: str
    summary: str
    created_at_ms: int
    status: str = "pending"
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

    async def register(self, account_id: str, body: dict[str, Any]) -> dict[str, Any]:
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
            # Free the old registration at once; the new one takes its ID.
            await self._end(reclaimed, "reclaimed")
            if (account_id, rsid) in self._by_id:  # pragma: no cover - raced
                raise ToolError(ErrorCode.REMOTE_SESSION_ID_TAKEN, f"{rsid} was just taken")

        return await self._create(account_id, rsid, runtime, label, machine,
                                  inbound, permissions, now)

    async def _create(
        self, account_id: str, rsid: str, runtime: str, label: str, machine: str,
        inbound: bool, permissions: bool, now: int,
    ) -> dict[str, Any]:
        # Reserve the ID before the first await.
        reclaim_token = secrets.token_urlsafe(24)
        reclaim_hash = hash_token(reclaim_token)
        placeholder = _Remote(
            account_id, rsid, "", "", b"", reclaim_hash, runtime, label, machine,
            inbound, permissions, now, now)
        self._by_id[(account_id, rsid)] = placeholder
        try:
            sid, *_ = await self._registry.create(
                {}, purpose={"title": f"remote session {rsid}", "kind": "remote"},
                owner_account_id=account_id)
            sess = await self._registry.get_or_raise(sid)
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
            self._by_id.pop((account_id, rsid), None)
            raise
        placeholder.session_id = sid
        placeholder.participant_id = p.participant_id
        placeholder.token_hash = hash_token(token)
        self._by_token[placeholder.token_hash] = placeholder
        self._reclaim[reclaim_hash] = _Reclaim(account_id, rsid)
        self._ensure_sweeper()
        await self._emit(account_id, "remote_session.started", self._event_data(placeholder))
        return {
            "remote_session_id": rsid, "session_id": sid,
            "participant_id": p.participant_id, "participant_token": token,
            "reclaim_token": reclaim_token,
        }

    def _auto_id(self, account_id: str) -> str:
        for _ in range(100):
            rsid = ID_PREFIX + secrets.token_hex(2)
            if (account_id, rsid) not in self._by_id:
                return rsid
        raise ToolError(ErrorCode.REMOTE_SESSION_LIMIT,  # pragma: no cover - 65k IDs
                        "could not find a free remote session ID")

    def list_for(self, account_id: str) -> list[dict[str, Any]]:
        out = [self._entry(r) for r in self._by_id.values()
               if r.account_id == account_id and r.session_id]
        out.sort(key=lambda e: (e["created_at_ms"], e["remote_session_id"]))
        return out

    async def rename(self, account_id: str, rsid: str, new_id: Any) -> dict[str, Any]:
        rec = self._by_id.get((account_id, rsid))
        if rec is None:
            raise _not_found()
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
        await self._end(rec, reason)

    async def _end(self, rec: _Remote, reason: str) -> None:
        if self._by_id.get((rec.account_id, rec.rsid)) is not rec:
            return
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
        account. ``origin`` ``cockpit`` is an account token (``from_rsid``
        optional: one of the account's own remote sessions); ``peer`` is a
        plugin, which must name its own remote session in ``from_rsid``."""
        sender: _Remote | None = None
        if principal.role == "plugin":
            if origin != "peer":
                raise _not_found()
            sender = self._plugin_rec(principal)
            if sender is None or from_rsid != sender.rsid:
                raise _not_found()
        else:
            if origin != "cockpit":
                raise _invalid("an account sends with origin cockpit")
            if from_rsid is not None:
                sender = self._by_id.get((principal.account_id, from_rsid)) \
                    if isinstance(from_rsid, str) else None
                if sender is None:
                    raise _not_found()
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
        if target is None:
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
        await sess.emit_event("remote.message", data, [target.participant_id])
        self._append(target, "user", self._store_text(text), self.clock_ms(), origin,
                     sender)
        if sender is not None and sender is not target:
            self._append(sender, "note", f"[SessionWeave · sent to @{target.rsid}]",
                         self.clock_ms())
        return {"message_id": message_id}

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
        if sum(1 for q in rec.asked.values() if q.status == "pending") \
                >= PENDING_PERMISSIONS_MAX:
            raise ToolError(ErrorCode.REMOTE_SESSION_LIMIT,
                            f"at most {PENDING_PERMISSIONS_MAX} pending permission requests")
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
        if decision not in ("allow", "deny"):
            raise _invalid("decision must be allow or deny")
        expected = "cockpit" if principal.role == "account" else "terminal"
        if source not in (None, expected):
            raise _invalid(f"source must be {expected} for this caller")
        perm = rec.asked.get(request_id) if isinstance(request_id, str) else None
        if perm is None:
            raise _not_found("permission request")
        # No await from the check to the change: of two racing answers exactly
        # one wins, the other sees an answered request.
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
        if state not in ("pending", "all"):
            raise _invalid("state must be pending or all")
        perms = [q.public() for q in rec.asked.values()
                 if state == "all" or q.status == "pending"]
        return {"permissions": perms}

    # --- liveness ---

    def online(self, rec: _Remote) -> bool:
        sess = self._registry.get(rec.session_id)
        return sess is not None and sess.has_subscribers(rec.participant_id)

    async def sweep(self) -> None:
        """Refresh presence; end the remote sessions whose plugin has been
        offline for more than the grace, or whose broker session is gone."""
        now = self.clock_ms()
        grace_ms = self.settings.offline_grace_s * 1000
        for rec in list(self._by_id.values()):
            if not rec.session_id:
                continue  # still being created
            sess = self._registry.get(rec.session_id)
            if sess is None:
                await self._end(rec, "session_gone")
            elif sess.has_subscribers(rec.participant_id):
                rec.last_seen_ms = now
                sess.bump_activity()  # a connected plugin keeps its session alive
            elif now - rec.last_seen_ms > grace_ms:
                await self._end(rec, "offline")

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
        if rec is None or (principal.role == "plugin" and rec.session_id != principal.session_id):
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

    def _entry(self, rec: _Remote) -> dict[str, Any]:
        return {
            "remote_session_id": rec.rsid, "session_id": rec.session_id,
            "runtime": rec.runtime, "agent_label": rec.agent_label,
            "machine": rec.machine, "inbound": rec.inbound,
            "permissions": rec.permissions, "online": self.online(rec),
            "created_at_ms": rec.created_at_ms, "last_seen_ms": rec.last_seen_ms,
        }

    @staticmethod
    def _event_data(rec: _Remote) -> dict[str, Any]:
        return {"remote_session_id": rec.rsid, "session_id": rec.session_id,
                "runtime": rec.runtime, "machine": rec.machine}

    async def _emit(self, account_id: str, kind: str, data: dict[str, Any]) -> None:
        try:
            await self._emit_account(account_id, kind, data)
        except Exception:
            log.exception("could not record account event %s", kind)


__all__ = ["RemotePrincipal", "RemoteSessionManager", "normalize_id"]
