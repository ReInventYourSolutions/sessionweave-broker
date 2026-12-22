"""Approvals: a launched agent asks before an operation, a decider answers.

Cooperative: the agent's instructions (its definition's ``approval`` mode and
types) tell it to ask before operations of the listed types (``by_type``) or
before every operation (``always``), to wait, and to act only on
``approved``. Nothing intercepts the operation itself: the definition's limits
stay the hard boundary.

The broker answers from the agent's *current* mode: ``auto`` approves at once
(``decided_by.role`` ``mode``); otherwise the request is ``pending`` until a
decider approves or denies it, or it expires (``SW_APPROVAL_TIMEOUT_S``).
Fail closed: only an explicit approval, or the mode being ``auto`` when the
broker answers, yields ``approved``. A request whose agent stops, or whose
session ends, is ``cancelled``.

Requests live in RAM only (like launches and plan C questions): a broker
restart forgets them, and the agent's next wait gets ``approval_not_found``
(its instructions say any error means "do not do it"). A final request is
kept an hour, then dropped.

Deciders (approve/deny, mode switch): the session's creator token, a
supervisor token, the owning account's token, the admin token; and the
composition's coordinator (its participant token) when the composition sets
``coordinator_approvals``: it may approve or deny the other agents' requests
and set their mode to ``always`` or ``definition`` (the latter only over a
definition that is not ``auto``, and only over an override it set itself:
never more autonomy than the operator delegated), never ``auto``, and never
decides its own requests (the operator does). Any other participant is never a decider.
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
from typing import TYPE_CHECKING, Any

from sessionweave.access import Principal
from sessionweave.config import ApprovalSettings
from sessionweave.errors import ErrorCode, ToolError

if TYPE_CHECKING:
    from sessionweave.launches import Launch, LaunchManager
    from sessionweave.session import Session

log = logging.getLogger(__name__)

TYPE_MAX_CHARS = 100
DESCRIPTION_MAX_CHARS = 2000
REASON_MAX_CHARS = 500
WAIT_MAX_S = 30.0
KEEP_FINAL_MS = 3_600_000
# Final requests kept per session (the oldest go first): an agent in ``auto``
# mode could otherwise fill the broker's memory within the hour.
KEEP_FINAL_PER_SESSION = 500
# Requests one launched agent may make per rolling window, in every mode (an
# agent asking in a loop must not flood the broker or the deciders).
RATE_MAX_REQUESTS = 60
RATE_WINDOW_MS = 60_000
STATES = ("pending", "all")
DECISIONS = ("approve", "deny")
MODES = ("definition", "auto", "always")
DEFINITION_MODES = ("auto", "by_type", "always")
_ACTIVE_LAUNCH = frozenset({"pending", "started", "joined"})

EmitAccountEvent = Callable[[str, str, dict[str, Any]], Awaitable[None]]
# The participant id of the coordinator that may decide approvals in a
# session (its composition opted in), else None.
CoordinatorOf = Callable[["Session"], "str | None"]

# --- redaction ---------------------------------------------------------------------

_AUTH_HEADER_RE = re.compile(r"(?im)\b((?:proxy-)?authorization\s*:\s*)[^\r\n]+")
# ``name=value`` and ``name: value`` (the value quoted or not; unquoted, it
# runs to whitespace, ``&``, ``;`` or ``,``).
_KV_RE = re.compile(
    r"(?i)(\b[A-Za-z0-9_.-]*(?:password|passwd|token|secret|key)\s*[:=]\s*)"
    r"(\"[^\"]*\"|'[^']*'|[^\s&;,]+)"
)
# A quoted name, ``"name": value`` (JSON) or ``"name"=value``: an unquoted
# value also stops at ``}`` and ``]``.
_JSON_KV_RE = re.compile(
    r"(?i)([\"'][A-Za-z0-9_.-]*(?:password|passwd|token|secret|key)[\"']\s*[:=]\s*)"
    r"(\"[^\"]*\"|'[^']*'|[^\s&;,}\]]+)"
)
_LONG_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{32,}")
# An MCP tool identifier ``mcp__<server>__<tool>`` is a name, not a secret. It
# is kept only when no word in it (split at ``_`` and ``-``) looks like key material:
# a word of 20 or more characters, or of 8 or more with letters and 3 or more digits.
_MCP_NAME_RE = re.compile(r"mcp__[A-Za-z0-9_-]+?__[A-Za-z0-9_-]+")
_MCP_WORD_MAX = 20
_DIGITS_RE = re.compile(r"[0-9]")


def _looks_random(word: str) -> bool:
    return len(word) >= _MCP_WORD_MAX or (
        len(word) >= 8 and any(c.isalpha() for c in word)
        and len(_DIGITS_RE.findall(word)) >= 3)
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
REDACTED = "[REDACTED]"


def redact_secrets(text: str) -> str:
    """``text`` with likely secrets replaced by ``[REDACTED]``: ``Authorization:``
    header values, ``password`` / ``token`` / ``secret`` / ``key`` values after
    ``=`` or ``:`` (also as a suffix, e.g. ``api_key=``; also the JSON form
    ``"token": "..."``) and bearer-like tokens (32 or more of
    ``[A-Za-z0-9_-]``)."""
    out = _AUTH_HEADER_RE.sub(lambda m: m.group(1) + REDACTED, text)
    out = _JSON_KV_RE.sub(lambda m: m.group(1) + REDACTED, out)
    out = _KV_RE.sub(lambda m: m.group(1) + REDACTED, out)
    return _LONG_TOKEN_RE.sub(_redact_long, out)


def _redact_long(m: re.Match[str]) -> str:
    word = m.group(0)
    if _MCP_NAME_RE.fullmatch(word) and not any(
            _looks_random(w) for w in re.split(r"[_-]+", word)):
        return word
    return REDACTED


def _invalid(message: str) -> ToolError:
    return ToolError(ErrorCode.APPROVAL_INVALID, message)


def _not_found() -> ToolError:
    return ToolError(
        ErrorCode.APPROVAL_NOT_FOUND,
        "no such approval request in this session (a broker restart forgets them):"
        " do not carry out the operation",
    )


def _forbidden(message: str) -> ToolError:
    return ToolError(ErrorCode.APPROVAL_FORBIDDEN, message)


def _clean_text(raw: Any, name: str, limit: int, *, required: bool) -> str | None:
    """Bounded, redacted text (newlines and tabs kept, other control
    characters replaced)."""
    if raw is None and not required:
        return None
    if not isinstance(raw, str) or len(raw) > limit:
        raise _invalid(f"{name} must be text of at most {limit} characters")
    if not raw.strip():
        if required:
            raise _invalid(f"{name} must not be empty")
        return None
    text = _CONTROL_RE.sub("?", raw.strip())
    return redact_secrets(text)[:limit]


def _clean_type(raw: Any, listed: tuple[str, ...]) -> tuple[str, bool]:
    """The type and whether it is one of the definition's ``listed`` types
    (case-insensitive, trimmed), decided before redaction. A listed type is
    kept as is (a long label like ``changes_to_local_configuration_files``
    is no secret); any other is redacted."""
    if not isinstance(raw, str):
        raise _invalid(f"type must be 1-{TYPE_MAX_CHARS} printable characters")
    t = raw.strip()
    if not 0 < len(t) <= TYPE_MAX_CHARS or not t.isprintable():
        raise _invalid(f"type must be 1-{TYPE_MAX_CHARS} printable characters")
    if t.lower() in {x.strip().lower() for x in listed}:
        return t, True
    # The type reaches the deciders and the approval.pending account event.
    return redact_secrets(t)[:TYPE_MAX_CHARS], False


# --- records -----------------------------------------------------------------------


@dataclass
class ApprovalRequest:
    request_id: str
    session_id: str
    launch_id: str
    participant_id: str
    profile_id: str
    machine: str
    type: str
    type_listed: bool
    description: str
    created_at_ms: int
    expires_at_ms: int
    status: str = "pending"
    decided_at_ms: int | None = None
    decided_by: dict[str, Any] | None = None
    reason: str | None = None
    # The session's owner account at creation (None in open mode): account events.
    owner_account: str | None = None
    timer: asyncio.TimerHandle | None = field(default=None, repr=False)
    done: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    # Held while pending, to tell the agent of an expiry; dropped once final.
    sess: Session | None = field(default=None, repr=False)

    def public(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "session_id": self.session_id,
            "launch_id": self.launch_id,
            "participant_id": self.participant_id,
            "profile_id": self.profile_id,
            "machine": self.machine,
            "type": self.type,
            "type_listed": self.type_listed,
            "description": self.description,
            "status": self.status,
            "created_at_ms": self.created_at_ms,
            "expires_at_ms": self.expires_at_ms,
            "decided_at_ms": self.decided_at_ms,
            "decided_by": None if self.decided_by is None else dict(self.decided_by),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ApprovalActor:
    """Who decides: ``role`` is ``operator`` (creator token or the owning
    account's token), ``supervisor``, ``admin`` or, with the coordinator
    opt-in, ``coordinator``. ``account_id``: the account behind an account
    token; ``participant_id``: a coordinator's participant."""

    role: str
    account_id: str | None = None
    participant_id: str | None = None


def actor_from_principal(
    sess: Session, principal: Principal, coordinator_of: CoordinatorOf | None = None,
) -> ApprovalActor:
    """The decider a resolved principal is, or ``approval_forbidden``.
    ``coordinator_of``: who may decide as the composition's coordinator."""
    if principal.role == "participant":
        pid = principal.participant_id
        if pid is not None and coordinator_of is not None and coordinator_of(sess) == pid:
            return ApprovalActor("coordinator", None, pid)
    if principal.role == "admin":
        return ApprovalActor("admin")
    if principal.role == "creator":
        return ApprovalActor("operator", principal.account_id)
    if principal.role == "supervisor":
        return ApprovalActor("supervisor")
    raise _forbidden(
        "only the session's operator (creator or owner account), a supervisor or the"
        " admin may decide approvals"
    )


def effective_mode(lch: Launch) -> str:
    """``auto``, ``by_type`` or ``always``: the override, else the definition's."""
    return lch.approval_definition_mode if lch.approval_mode == "definition" \
        else lch.approval_mode


def agent_entry(lch: Launch) -> dict[str, Any]:
    return {
        "launch_id": lch.launch_id,
        "participant_id": lch.participant_id,
        "profile_id": lch.profile_id,
        "machine": lch.machine,
        "definition_mode": lch.approval_definition_mode,
        "types": list(lch.approval_types),
        "mode": lch.approval_mode,
    }


# --- the manager -------------------------------------------------------------------


class ApprovalManager:
    """The approval requests of this broker (RAM only)."""

    def __init__(
        self,
        launches: LaunchManager,
        emit_account_event: EmitAccountEvent,
        settings: ApprovalSettings,
        clock_ms: Callable[[], int],
        coordinator_of: CoordinatorOf | None = None,
    ) -> None:
        self._launches = launches
        self._coordinator_of = coordinator_of
        self._emit_account = emit_account_event
        self.settings = settings
        self.clock_ms = clock_ms
        self._requests: dict[str, ApprovalRequest] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        # Request times (manager clock, ms) per launch, for the rate limit.
        self._asked: dict[str, collections.deque[int]] = {}

    # --- queries ---

    def actor(self, sess: Session, principal: Principal) -> ApprovalActor:
        """The decider ``principal`` is in ``sess`` (with the coordinator
        opt-in), or ``approval_forbidden``."""
        return actor_from_principal(sess, principal, self._coordinator_of)

    def get(self, request_id: str) -> ApprovalRequest | None:
        return self._requests.get(request_id)

    def _of_session(self, sid: str) -> list[ApprovalRequest]:
        return [r for r in self._requests.values() if r.session_id == sid]

    def _lookup(self, sess: Session, request_id: Any) -> ApprovalRequest:
        req = self._requests.get(request_id) if isinstance(request_id, str) else None
        if req is None or req.session_id != sess.session_id:
            raise _not_found()
        return req

    def _launched(self, sess: Session, principal: Principal) -> Launch:
        """The joined launch of the calling participant, or
        ``approval_not_launched_agent``."""
        pid = principal.participant_id if principal.role == "participant" else None
        if pid is not None:
            for lch in reversed(self._launches.launches_for(sess.session_id)):
                if lch.participant_id == pid and lch.status == "joined":
                    return lch
        raise ToolError(
            ErrorCode.APPROVAL_NOT_LAUNCHED_AGENT,
            "only an agent launched into this session asks for approvals, for itself",
        )

    # --- the agent ---

    async def request(
        self, sess: Session, principal: Principal, *, type: str, description: str
    ) -> dict[str, Any]:
        """A launched agent asks before an operation: the request object,
        ``approved`` at once when its effective mode is ``auto``."""
        lch = self._launched(sess, principal)
        kind, listed = _clean_type(type, lch.approval_types)
        text = _clean_text(description, "description", DESCRIPTION_MAX_CHARS, required=True)
        if text is None or lch.participant_id is None:  # pragma: no cover - defensive
            raise ToolError(ErrorCode.APPROVAL_NOT_LAUNCHED_AGENT,
                            "only a joined launched agent asks for approvals")
        self._prune()
        timeout_s = self.settings.timeout_s
        # Synchronous from the count to the insert: concurrent asks of one
        # agent cannot overshoot the pending limit.
        pending = sum(1 for r in self._requests.values()
                      if r.launch_id == lch.launch_id and r.status == "pending")
        mode = effective_mode(lch)
        if mode != "auto" and pending >= self.settings.pending_max:
            raise ToolError(
                ErrorCode.APPROVAL_PENDING_LIMIT,
                f"at most {self.settings.pending_max} pending approval requests per agent:"
                " wait for an answer first",
            )
        now = self.clock_ms()
        asked = self._asked.setdefault(lch.launch_id, collections.deque())
        while asked and asked[0] <= now - RATE_WINDOW_MS:
            asked.popleft()
        if len(asked) >= RATE_MAX_REQUESTS:
            raise ToolError(
                ErrorCode.APPROVAL_PENDING_LIMIT,
                f"at most {RATE_MAX_REQUESTS} approval requests per agent per"
                f" {RATE_WINDOW_MS // 1000} s: slow down",
            )
        asked.append(now)
        req = ApprovalRequest(
            request_id="agr_" + secrets.token_hex(8),
            session_id=sess.session_id, launch_id=lch.launch_id,
            participant_id=lch.participant_id, profile_id=lch.profile_id,
            machine=lch.machine, type=kind, type_listed=listed,
            description=text, created_at_ms=now, expires_at_ms=now + timeout_s * 1000,
            owner_account=sess.auth.owner_account_id,
        )
        self._requests[req.request_id] = req
        if mode == "auto":
            self._final(req, "approved", {"role": "mode", "account_id": None}, None)
            self._trim(sess.session_id)
            # No account event: the answer is the record (a looping agent in
            # auto mode must not grow the persisted event log).
            return req.public()
        req.sess = sess
        req.timer = asyncio.get_running_loop().call_later(
            timeout_s, self._expire, req.request_id)
        await self._account(req, "approval.pending", {
            "session_id": req.session_id, "request_id": req.request_id,
            "launch_id": req.launch_id, "profile_id": req.profile_id,
            "machine": req.machine, "type": req.type, "expires_at_ms": req.expires_at_ms,
        })
        return req.public()

    async def wait(
        self, sess: Session, principal: Principal, request_id: str, wait_s: float
    ) -> dict[str, Any]:
        """The request object; while ``pending``, waits up to ``wait_s``
        (0..30) seconds for its outcome. The requesting agent reads only its
        own requests; deciders (an opted-in coordinator included) read any of
        the session's."""
        self._prune()
        if principal.role == "participant":
            req = self._lookup(sess, request_id)
            if req.participant_id != principal.participant_id:
                try:
                    self.actor(sess, principal)
                except ToolError:
                    raise _forbidden(
                        "an agent may only read its own approval requests") from None
        else:
            self.actor(sess, principal)
            req = self._lookup(sess, request_id)
        wait = min(max(float(wait_s), 0.0), WAIT_MAX_S)
        if req.status == "pending" and wait > 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(req.done.wait(), wait)
        return req.public()

    # --- deciders ---

    async def decide(
        self, sess: Session, actor: ApprovalActor, request_id: str, decision: str,
        reason: str | None,
    ) -> dict[str, Any]:
        """Approve or deny a pending request; a final one is ``approval_decided``."""
        if decision not in DECISIONS:
            raise _invalid(f"decision must be one of {list(DECISIONS)}")
        why = _clean_text(reason, "reason", REASON_MAX_CHARS, required=False)
        self._prune()
        req = self._lookup(sess, request_id)
        if actor.role == "coordinator" and req.participant_id == actor.participant_id:
            raise _forbidden("the coordinator never decides its own approval requests:"
                             " the operator does")
        # No await from the check to the change: of two racing decisions
        # exactly one wins, the other sees a final status.
        if req.status != "pending":
            raise ToolError(ErrorCode.APPROVAL_DECIDED,
                            f"this request is already {req.status}")
        status = "approved" if decision == "approve" else "denied"
        self._final(req, status, {"role": actor.role, "account_id": actor.account_id}, why)
        await self._announce(sess, req)
        return req.public()

    async def set_mode(
        self, sess: Session, actor: ApprovalActor, launch_id: str, mode: str
    ) -> dict[str, Any]:
        """Switch a running agent's mode (``definition``, ``auto``, ``always``);
        its types never change. Switching to an effective ``auto`` approves its
        pending requests (``decided_by.role`` ``mode``, with who switched)."""
        if mode not in MODES:
            raise _invalid(f"mode must be one of {list(MODES)}")
        lch = self._launches.get(launch_id) if isinstance(launch_id, str) else None
        if lch is None or lch.session_id != sess.session_id or lch.status not in _ACTIVE_LAUNCH:
            raise ToolError(ErrorCode.LAUNCH_NOT_FOUND,
                            "no running launched agent with this launch id in this session")
        if actor.role == "coordinator":
            if lch.participant_id == actor.participant_id:
                raise _forbidden("the coordinator never sets its own approval mode")
            if mode == "auto" or (mode == "definition"
                                  and lch.approval_definition_mode == "auto"):
                raise _forbidden("the coordinator may set always, or definition when the"
                                 " agent's definition is not auto; never auto")
            # Never more autonomy than the operator delegated: an override the
            # operator (supervisor, admin) set stays until one of them lifts it.
            setter = (lch.approval_mode_by or {}).get("role")
            if mode == "definition" and lch.approval_mode != "definition" \
                    and setter != "coordinator":
                raise _forbidden("the coordinator may set definition only over a mode it"
                                 " set itself; the operator set this one")
        if mode == "definition":
            lch.approval_mode_by = None
        elif not (actor.role == "coordinator" and lch.approval_mode == mode):
            # The coordinator repeating the operator's mode keeps the operator
            # as its setter (else it could lift it next).
            lch.approval_mode_by = {"role": actor.role, "account_id": actor.account_id}
        lch.approval_mode = mode
        if actor.role != "coordinator":
            # An operator's ``always`` is kept per (session, profile):
            # a new launch of that profile starts with it. Never ``auto``, and
            # never the coordinator's own overrides.
            if mode == "always" and lch.approval_mode_by is not None:
                self._launches.record_operator_always(lch, lch.approval_mode_by)
            else:
                self._launches.clear_operator_always(lch)
        approved: list[ApprovalRequest] = []
        if effective_mode(lch) == "auto":
            for req in list(self._requests.values()):
                if req.launch_id == lch.launch_id and req.status == "pending":
                    self._final(req, "approved",
                                {"role": "mode", "account_id": actor.account_id}, None)
                    approved.append(req)
        await self._account_session(sess, "approval.mode", {
            "session_id": sess.session_id, "launch_id": lch.launch_id, "mode": mode,
            "by_role": actor.role,
        })
        for req in approved:
            await self._announce(sess, req)
        return agent_entry(lch)

    # --- lifecycle hooks ---

    def cancel_for_launch(self, launch_id: str) -> None:
        """The agent stopped (or its session ended): its pending requests are
        ``cancelled`` and their waiters wake. Synchronous (called from the
        launch manager, possibly under the session lock)."""
        self._asked.pop(launch_id, None)
        for req in list(self._requests.values()):
            if req.launch_id != launch_id or req.status != "pending":
                continue
            sess = req.sess
            self._final(req, "cancelled", None, None)
            if sess is not None:
                self._spawn(self._announce(sess, req))
            else:
                self._spawn(self._account(req, "approval.decided", self._decided_data(req)))

    def cancel_timers(self) -> list[asyncio.Task[None]]:
        """Cancel every expiry timer and background task (shutdown); returns the
        cancelled tasks, which the caller awaits before closing the store."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        for req in self._requests.values():
            if req.timer is not None:
                req.timer.cancel()
                req.timer = None
        return tasks

    # --- internals ---

    def _expire(self, request_id: str) -> None:
        req = self._requests.get(request_id)
        if req is None or req.status != "pending":
            return
        sess = req.sess
        req.timer = None
        self._final(req, "expired", None, None)
        if sess is not None:
            self._spawn(self._announce(sess, req))

    def _final(self, req: ApprovalRequest, status: str, by: dict[str, Any] | None,
               reason: str | None) -> None:
        """Make ``req`` final and wake its waiters (synchronous)."""
        req.status = status
        req.decided_at_ms = self.clock_ms()
        req.decided_by = by
        req.reason = reason
        req.sess = None
        if req.timer is not None:
            req.timer.cancel()
            req.timer = None
        req.done.set()

    @staticmethod
    def _decided_data(req: ApprovalRequest) -> dict[str, Any]:
        by = req.decided_by
        return {"session_id": req.session_id, "request_id": req.request_id,
                "status": req.status, "by_role": None if by is None else by.get("role")}

    async def _announce(self, sess: Session, req: ApprovalRequest) -> None:
        """A final request: ``approval.decided`` to the agent (session event)
        and to the owner account."""
        try:
            await sess.emit_event("approval.decided",
                                  {"request_id": req.request_id, "status": req.status},
                                  [req.participant_id])
        except Exception:
            log.exception("could not deliver approval.decided for %s", req.request_id)
        await self._account(req, "approval.decided", self._decided_data(req))

    async def _account(self, req: ApprovalRequest, kind: str, data: dict[str, Any]) -> None:
        if req.owner_account is None:
            return
        await self._emit(req.owner_account, kind, data)

    async def _account_session(self, sess: Session, kind: str, data: dict[str, Any]) -> None:
        owner = sess.auth.owner_account_id
        if owner is None:
            return
        await self._emit(owner, kind, data)

    async def _emit(self, account_id: str, kind: str, data: dict[str, Any]) -> None:
        try:
            await self._emit_account(account_id, kind, data)
        except Exception:
            log.exception("could not record account event %s", kind)

    def _spawn(self, coro: Any) -> None:
        async def _guarded() -> None:
            try:
                await coro
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("approval background task failed")

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - no running loop
            coro.close()
            return
        task = loop.create_task(_guarded())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _prune(self) -> None:
        """Drop the requests final for more than an hour."""
        cutoff = self.clock_ms() - KEEP_FINAL_MS
        for rid in [rid for rid, r in self._requests.items()
                    if r.status != "pending" and r.decided_at_ms is not None
                    and r.decided_at_ms < cutoff]:
            del self._requests[rid]

    def _trim(self, sid: str) -> None:
        """Keep at most ``KEEP_FINAL_PER_SESSION`` final requests of ``sid``."""
        finals = [r for r in self._of_session(sid) if r.status != "pending"]
        if len(finals) <= KEEP_FINAL_PER_SESSION:
            return
        finals.sort(key=lambda r: (r.decided_at_ms or 0, r.created_at_ms))
        for r in finals[: len(finals) - KEEP_FINAL_PER_SESSION]:
            del self._requests[r.request_id]

    def list_requests(self, sess: Session, *, state: str = "pending") -> dict[str, Any]:
        """``{requests, agents}`` of the session (the caller checked the
        decider): pending requests or all kept ones, oldest first; the
        running launched agents with their modes."""
        if state not in STATES:
            raise _invalid(f"state must be one of {list(STATES)}")
        self._prune()
        reqs = [r for r in self._of_session(sess.session_id)
                if state == "all" or r.status == "pending"]
        # stable sort: requests made in the same millisecond keep their creation order
        reqs.sort(key=lambda r: r.created_at_ms)
        agents = [agent_entry(lch) for lch in self._launches.launches_for(sess.session_id)
                  if lch.status in _ACTIVE_LAUNCH]
        return {"requests": [r.public() for r in reqs], "agents": agents}

    # Last in the class: the name shadows the builtin in the class namespace.
    list = list_requests
