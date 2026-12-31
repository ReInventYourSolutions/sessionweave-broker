"""CompositionManager: the lifecycle of composed sessions.

``start`` checks the team (the owner's machines, online, free slots, a
coordinator-capable coordinator on a launcher with the ``composition``
feature), creates the session through ``session_create``, stores the
composition and launches the coordinator through ``LaunchManager`` with the
broker-rendered brief; the coordinator launches the team itself.

Live compositions are kept in RAM (authoritative while live) and written
through to the persistence DB on every change; a composition's ``version``
grows with each change, under one lock per composition, and long-polling
readers wait on one condition per composition. ``_end`` is the single end
path (B4): idempotent, it marks the composition ended before deleting the
session, which stops every launched agent.

Every operation here is shared by the REST routes (``compositions_api``),
the MCP tools and the CLI.
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import hashlib
import hmac
import logging
import math
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from sessionweave.access import Principal, admin_matches, hash_token
from sessionweave.account_events import Origin
from sessionweave.accounts import TOKEN_PREFIX as ACCOUNT_TOKEN_PREFIX
from sessionweave.composition_actions import Dialogue, cancel_questions
from sessionweave.compositions import (
    CID_RE,
    GRACE_MAX_S,
    REPORT_CHUNK_BYTES,
    REPORT_MAX_BYTES,
    Composition,
    CompositionStore,
    LiveExtras,
    ReportMeta,
    composition_brief,
    iso_ms,
    new_composition_id,
    now_ms,
    validate_composition,
)
from sessionweave.config import composition_settings
from sessionweave.errors import NETWORK_NOT_APPROVED_MESSAGE, ErrorCode, ToolError
from sessionweave.launchers import OPEN_OWNER
from sessionweave.supervisor import NoteRateLimiter

if TYPE_CHECKING:
    from sessionweave.launchers import _Launcher
    from sessionweave.launches import Launch
    from sessionweave.session import Session
    from sessionweave.tools import ToolDeps

log = logging.getLogger(__name__)

# Long-poll bound of composition_get (seconds).
WAIT_MAX_S = 30.0
NOT_FOUND_MESSAGE = "no such composition (or this credential does not reach it)"
# The session end reason of each composition end reason (session.ended,
# agent.stopped keeps session_ended).
SESSION_END_REASONS = {
    "completed": "composition_completed",
    "time_limit": "composition_time_limit",
    "closed": "composition_closed",
    "coordinator_failed": "composition_coordinator_failed",
    "coordinator_gone": "composition_coordinator_gone",
}

Role = Literal["admin", "operator", "coordinator", "member", "open"]


def _not_found() -> ToolError:
    return ToolError(ErrorCode.COMPOSITION_NOT_FOUND, NOT_FOUND_MESSAGE)


def _unavailable() -> ToolError:
    return ToolError(
        ErrorCode.COMPOSITIONS_UNAVAILABLE,
        "compositions need the broker's persistence DB (SW_PERSISTENCE_DB_PATH)",
    )


def _bad(message: str) -> ToolError:
    return ToolError(ErrorCode.INVALID_REQUEST, message)


_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
# A launcher's report_info / report_read error -> what the caller is told.
_REPORT_ERRORS = {
    "report_missing": "the coordinator has not written its report file",
    "report_too_large": "the report file is larger than 1 MiB",
    "report_unsafe": "the report file is unsafe (not a regular file)",
    "unknown_launch": "the coordinator's launcher does not know its launch",
}
_DAY_MS = 86_400_000
PRUNE_INTERVAL_MS = 3_600_000


@dataclass(frozen=True)
class Actor:
    """Who intervenes: ``coordinator``, ``operator`` or ``admin`` (an operator
    acting with the relay admin token)."""

    by: Literal["coordinator", "operator", "admin"]

    @property
    def is_coordinator(self) -> bool:
        return self.by == "coordinator"


@dataclass(frozen=True)
class ReportBody:
    """A report relayed from the coordinator's machine (never stored)."""

    data: bytes
    meta: ReportMeta

    @property
    def text(self) -> str:
        return self.data.decode("utf-8", errors="replace")

    def answer(self) -> dict[str, Any]:
        """The MCP answer of composition_report_get."""
        m = self.meta
        return {"text": self.text, "seq": m.seq, "partial": m.partial, "declared": m.declared,
                "size": m.size, "sha256": m.sha256}


def _launch_status(lch: Launch | None, fallback: str) -> str:
    return fallback if lch is None else lch.status


class CompositionManager:
    """Compositions of this broker (see the module docstring)."""

    def __init__(self, deps: ToolDeps, store: CompositionStore | None) -> None:
        self._deps = deps
        self.store = store
        settings = composition_settings(os.environ)
        self.max_active = settings.max_active
        self.retention_days = settings.retention_days
        self.min_time_limit_s = settings.min_time_limit_s
        self.min_grace_s = settings.min_grace_s
        self.clock_ms: Callable[[], int] = now_ms
        self._live: dict[str, Composition] = {}
        self._by_session: dict[str, str] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._conds: dict[str, asyncio.Condition] = {}
        # The coordinator's view of the team (brief members), per live composition.
        self._members: dict[str, list[dict[str, Any]]] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        # The time-limit / grace timers of each live composition.
        self._timers: dict[str, list[asyncio.TimerHandle]] = {}
        # Compositions whose last write failed (retried in the background).
        self._unsaved: dict[str, Composition] = {}
        # Serialises count-then-create per owner (max_active).
        self._owner_locks: dict[str, asyncio.Lock] = {}
        # The end timer of an operator close with a grace period.
        self._close_timers: dict[str, asyncio.TimerHandle] = {}
        # RAM-only questions and alerts per live composition.
        self._dialogues: dict[str, Dialogue] = {}
        self.min_question_s = settings.min_question_s
        self.max_extensions = settings.max_extensions
        self.relaunch_wait_s: float = settings.relaunch_wait_s
        # The per-session order budget (shared with the supervisor notes).
        self.order_limiter = NoteRateLimiter(per_minute=30, per_hour=200)
        # The configured public URL (SW_PUBLIC_BASE_URL) for launch orders.
        self.broker_url: str | None = os.environ.get(
            "SW_PUBLIC_BASE_URL", "").rstrip("/") or None

    @property
    def available(self) -> bool:
        return self.store is not None

    def _require_store(self) -> CompositionStore:
        if self.store is None:
            raise _unavailable()
        return self.store

    def _lock(self, cid: str) -> asyncio.Lock:
        return self._locks.setdefault(cid, asyncio.Lock())

    def _cond(self, cid: str) -> asyncio.Condition:
        return self._conds.setdefault(cid, asyncio.Condition())

    async def _notify(self, cid: str) -> None:
        cond = self._conds.get(cid)
        if cond is not None:
            async with cond:
                cond.notify_all()

    async def _save(self, c: Composition) -> None:
        """Bump ``version``, write ``c`` through and wake the readers (the
        caller holds the composition's lock)."""
        c.version += 1
        store = self._require_store()
        await store.update(c)
        await self._notify(c.composition_id)

    async def _save_or_retry(self, c: Composition) -> None:
        """``_save`` for the enforcement paths (end, time warning): a failed
        write is logged and retried in the background, never raised, so the
        end and the grace timer do not depend on the DB."""
        c.version += 1
        await self._notify(c.composition_id)
        try:
            await self._require_store().update(c)
        except Exception:
            log.exception("could not write composition %s; retrying", c.composition_id)
            self._unsaved[c.composition_id] = c
            self._spawn(self._retry_writes())

    async def _retry_writes(self, attempts: int = 8, delay_s: float = 1.0) -> None:
        """Write the compositions whose write failed, with backoff."""
        for i in range(attempts):
            await asyncio.sleep(min(delay_s * 2 ** i, 300.0))
            if await self.flush_unsaved():
                return

    async def flush_unsaved(self) -> bool:
        """Retry the failed writes; True when none is left."""
        store = self.store
        if store is None:
            return True
        for cid, c in list(self._unsaved.items()):
            try:
                await store.update(c)
            except Exception:
                log.warning("composition %s still not written", cid)
                continue
            if self._unsaved.get(cid) is c:
                del self._unsaved[cid]
        return not self._unsaved

    def _spawn(self, coro: Any) -> None:
        async def _guarded() -> None:
            try:
                await coro
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("composition background task failed")

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - no running loop
            coro.close()
            return
        task = loop.create_task(_guarded())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _composition(self, cid: str) -> Composition | None:
        if not CID_RE.match(cid):
            return None
        live = self._live.get(cid)
        if live is not None:
            return live
        return await self._require_store().get(cid)

    async def _event(self, c: Composition, kind: str, data: dict[str, Any]) -> None:
        """An account event for the owner account (none in open mode)."""
        if not c.owner:
            return
        from sessionweave.tools import emit_account_event

        await emit_account_event(self._deps, c.owner, kind, data)

    # --- credentials -----------------------------------------------------------

    async def _role(
        self, c: Composition, token: str | None, origin: Origin, session_id: str | None,
    ) -> Role | None:
        """Who ``token`` is for ``c`` (None: it does not reach it)."""
        deps = self._deps
        if session_id is not None and session_id != c.session_id:
            return None
        if not token:
            # LAN trust: only a composition of an open-mode broker is readable
            # without a credential (never an admin-made one in account mode).
            open_mode = self._deps.session_creation == "open"
            return "open" if open_mode and c.owner == OPEN_OWNER else None
        if admin_matches(token, deps.admin_token):
            return "admin"
        if hmac.compare_digest(hash_token(token), c.creator_token_hash):
            return "operator"
        if token.startswith(ACCOUNT_TOKEN_PREFIX):
            if deps.accounts is None:
                return None
            res = await deps.accounts.authenticate(token, now_ms(), origin)
            if res.account is None:
                if res.refusal == "network":
                    raise ToolError(ErrorCode.NETWORK_NOT_APPROVED,
                                    NETWORK_NOT_APPROVED_MESSAGE)
                return None
            return "operator" if c.owner and res.account.account_id == c.owner else None
        sess = deps.registry.get(c.session_id) if c.live else None
        if sess is not None:
            principal = sess.auth.match(token, now_ms())
            pid = principal.participant_id if principal is not None else None
            if (principal is not None and principal.role == "participant"
                    and pid is not None and pid in sess._participants):
                # The composition's coordinator while it still holds the session's
                # coordinator role: a moved or removed coordinator loses its powers.
                is_coord = (pid == c.coordinator.get("participant_id")
                            and sess.coordinator_id == pid)
                return "coordinator" if is_coord else "member"
        return None

    def approvals_coordinator(self, sess: Session) -> str | None:
        """The participant id of the coordinator that may decide approvals
        in ``sess``: the live composition's coordinator, while it still holds
        the session's coordinator role, when the definition sets
        ``coordinator_approvals``; else None."""
        cid = self._by_session.get(sess.session_id)
        c = self._live.get(cid) if cid is not None else None
        if c is None or not c.live or not c.definition.coordinator_approvals:
            return None
        pid = c.coordinator.get("participant_id")
        if (isinstance(pid, str) and sess.coordinator_id == pid
                and pid in sess._participants):
            return pid
        return None

    def _refuse(self, cid: str, origin: Origin) -> ToolError:
        """A credential that does not reach composition ``cid``: counted per
        (composition, source IP); once throttled, RATE_LIMITED (a credential
        that reaches it always passes)."""
        limiter = self._deps.auth_limiter
        if limiter.is_throttled(cid, origin.ip):
            return ToolError(ErrorCode.RATE_LIMITED, "too many invalid credentials; retry later")
        limiter.record_failure(cid, origin.ip)
        return _not_found()

    async def resolve(
        self, cid: str, token: str | None, origin: Origin, *, session_id: str | None = None,
    ) -> tuple[Composition, Role]:
        """The composition and the caller's role; COMPOSITION_NOT_FOUND for an
        unknown id and for a credential that does not reach it (ids are not
        probeable). A team member's participant token resolves to ``member``
        (callers refuse it)."""
        self._require_store()
        c = await self._composition(cid)
        if c is None:
            raise _not_found()
        role = await self._role(c, token, origin, session_id)
        if role is None:
            if token:
                raise self._refuse(cid, origin)
            raise _not_found()
        return c, role

    async def actor(
        self, cid: str, token: str | None, origin: Origin, *, allow: frozenset[str],
    ) -> tuple[Composition, Actor]:
        """Who intervenes on a live composition: the coordinator (its
        participant token) and/or the operator (creator token, owner account,
        admin), as ``allow`` permits. Unknown or unreachable:
        COMPOSITION_NOT_FOUND; a credential of the composition without the
        right: PERMISSION_DENIED; then an ended composition: COMPOSITION_ENDED."""
        c, role = await self.resolve(cid, token, origin)
        if role == "coordinator" and "coordinator" in allow:
            actor = Actor("coordinator")
        elif role in ("operator", "admin") and "operator" in allow:
            actor = Actor("admin" if role == "admin" else "operator")
        else:
            who = " or ".join(sorted(allow))
            raise ToolError(ErrorCode.PERMISSION_DENIED,
                            f"only the composition's {who} may do this")
        if not c.live:
            raise ToolError(ErrorCode.COMPOSITION_ENDED, "the composition has ended")
        return c, actor

    async def access(
        self, cid: str, token: str | None, origin: Origin, *,
        need: Literal["read", "manage", "coordinator"], session_id: str | None = None,
    ) -> Composition:
        """The composition if the caller may ``need`` it: ``read`` (operator,
        admin, the coordinator; anyone on an open-mode composition),
        ``manage`` (creator token, owner account, admin) or ``coordinator``
        (the coordinator's participant token). Unknown ids and credentials
        that do not reach it are COMPOSITION_NOT_FOUND; a credential of the
        composition without the right is PERMISSION_DENIED."""
        c, role = await self.resolve(cid, token, origin, session_id=session_id)
        if need == "read":
            if role == "member":
                raise _not_found()
            return c
        if need == "manage":
            if role in ("admin", "operator"):
                return c
            if role == "open":
                raise ToolError(
                    ErrorCode.PERMISSION_DENIED,
                    "needs the composition's creator token (or the admin token)",
                )
            raise ToolError(ErrorCode.PERMISSION_DENIED,
                            "only the composition's operator may do this")
        if role != "coordinator":
            raise ToolError(ErrorCode.PERMISSION_DENIED,
                            "only the composition's coordinator may do this")
        return c

    # --- views -----------------------------------------------------------------

    async def _machine_name(self, owner: str, key: str) -> str | None:
        lnc = self._deps.launchers.by_key(owner, key)
        if lnc is not None:
            return lnc.machine
        machines = self._deps.machines
        if machines is None:
            return None
        try:
            return (await machines.get_machine(owner, key)).machine
        except ToolError:
            return None

    async def _team(self, c: Composition) -> list[dict[str, Any]]:
        """Each team member with its newest launch in the session."""
        coord_lid = c.coordinator.get("launch_id")
        newest: dict[tuple[str, str], Launch] = {}
        for lch in self._deps.launches.launches_for(c.session_id):
            if lch.launch_id == coord_lid or lch.launcher_key is None:
                continue
            newest[(lch.launcher_key, lch.profile_id)] = lch
        out: list[dict[str, Any]] = []
        for ref in c.definition.team:
            member = newest.get((ref.launcher_key, ref.profile_id))
            machine = member.machine if member is not None else await self._machine_name(
                c.owner, ref.launcher_key)
            entry: dict[str, Any] = {
                "launcher_key": ref.launcher_key, "profile_id": ref.profile_id,
                "machine": machine,
                "launch_id": None if member is None else member.launch_id,
                "participant_id": None if member is None else member.participant_id,
                "status": _launch_status(member, "not_launched"),
            }
            if member is not None and member.message is not None:
                entry["message"] = member.message  # the launcher's explanation
            out.append(entry)
        return out

    def _brief(self, c: Composition) -> str:
        members = self._members.get(c.composition_id)
        if members is None:
            members = [{"launcher_key": r.launcher_key, "profile_id": r.profile_id}
                       for r in c.definition.team]
        return composition_brief(c, members)

    def live_extras(self, c: Composition) -> LiveExtras:
        """The RAM-only questions (pending) and alerts (last 20) of a live
        composition."""
        dialogue = self._dialogues.get(c.composition_id)
        if dialogue is None:
            return LiveExtras([], [])
        return LiveExtras([q.public() for q in dialogue.questions.values()],
                          [dict(a) for a in dialogue.alerts])

    async def view(self, c: Composition, role: Role) -> dict[str, Any]:
        """The public Composition for a caller with ``role``."""
        store = self._require_store()
        coordinator = dict(c.coordinator)
        if c.live:
            lch = self._deps.launches.get(str(coordinator.get("launch_id")))
            if lch is not None and coordinator.get("status") not in ("stopped", "failed"):
                coordinator["status"] = lch.status
        live = self.live_extras(c) if c.live and role in (
            "admin", "operator", "coordinator") else None
        out = c.public(await self._team(c), self._brief(c), live=live,
                       changes=await store.changes(c.composition_id))
        out["coordinator"] = coordinator
        return out

    async def get(
        self, cid: str, token: str | None, origin: Origin, *,
        wait: float = 0.0, since: int | None = None,
    ) -> dict[str, Any]:
        """The composition; with ``since``, waits up to ``wait`` seconds
        (0..30) for a version newer than ``since``."""
        if isinstance(wait, bool) or not isinstance(wait, (int, float)) or not (
                math.isfinite(wait) and 0 <= wait <= WAIT_MAX_S):
            raise _bad(f"wait must be a number of seconds from 0 to {int(WAIT_MAX_S)}")
        if since is not None and (isinstance(since, bool) or not isinstance(since, int)
                                  or since < 0):
            raise _bad("since must be a non-negative integer (a composition version)")
        c, role = await self.resolve(cid, token, origin)
        if role == "member":  # a team member reads the session, not the composition
            raise _not_found()
        if since is not None and wait > 0 and c.version <= since and c.live:
            cond = self._cond(cid)

            def newer() -> bool:
                cur = self._live.get(cid)
                return cur is None or cur.version > since

            with contextlib.suppress(TimeoutError):
                async with cond:
                    await asyncio.wait_for(cond.wait_for(newer), wait)
            c = await self._composition(cid) or c
        return await self.view(c, role)

    # --- start -----------------------------------------------------------------

    async def _check_ref(
        self, owner: str, key: str, profile_id: str, where: str,
    ) -> tuple[_Launcher, dict[str, Any]]:
        lnc = self._deps.launchers.by_key(owner, key)
        if lnc is None:
            name = None
            if self._deps.machines is not None:
                with contextlib.suppress(ToolError):
                    name = (await self._deps.machines.get_machine(owner, key)).machine
            raise ToolError(
                ErrorCode.LAUNCHER_OFFLINE,
                f"{where}: the machine {name} is offline" if name is not None
                else f"{where}: its machine is offline or not one of the owner's machines",
            )
        prof = lnc.profiles.get(profile_id)
        if prof is None:
            raise ToolError(ErrorCode.PROFILE_NOT_FOUND,
                            f"{where}: the machine {lnc.machine} does not offer that agent")
        return lnc, prof

    async def start(
        self, body: dict[str, Any], *, bearer: str | None, origin: Origin,
        public_base_url: str | None, broker_url: str | None,
    ) -> dict[str, Any]:
        """Start a composed session (see the module docstring). Every refusal
        happens before anything is created."""
        from sessionweave.tools import _creation_owner, _owner_name, session_create

        store = self._require_store()
        deps = self._deps
        if not isinstance(body, dict):
            raise _bad("the body must be an object with definition")
        extra = [k for k in body if k not in ("definition", "owner_account_id")]
        if extra:
            raise _bad("unknown keys in the body; allowed: definition, owner_account_id")
        requested_owner = body.get("owner_account_id")
        if requested_owner is not None and not isinstance(requested_owner, str):
            raise _bad("owner_account_id must be a string")
        owner_id = (await _creation_owner(deps, requested_owner, bearer, origin)).account_id
        owner = owner_id or OPEN_OWNER
        if "definition" not in body:
            raise _bad("definition is required")
        d = validate_composition(body["definition"], min_time_limit_s=self.min_time_limit_s,
                                 min_grace_s=self.min_grace_s)
        # Count and create under the owner's lock: concurrent starts cannot
        # exceed max_active (the row is inserted before the lock is released).
        async with self._owner_locks.setdefault(owner, asyncio.Lock()):
            if await store.count_live(owner) >= self.max_active:
                raise ToolError(ErrorCode.COMPOSITION_LIMIT,
                                f"at most {self.max_active} live compositions per owner")
            coord_lnc, coord_prof = await self._check_ref(
                owner, d.coordinator.launcher_key, d.coordinator.profile_id, "coordinator")
            if not coord_prof.get("coordinator_capable"):
                raise _bad(f"coordinator: {coord_lnc.machine}/{coord_prof['id']} is not"
                           " coordinator-capable")
            if "composition" not in coord_lnc.v2.features:
                raise ToolError(
                    ErrorCode.LAUNCHER_CAPABILITY_MISSING,
                    f"coordinator: the launcher of {coord_lnc.machine} cannot host a"
                    " composition's coordinator (needs Runner 0.10.0+)",
                )
            checked = [(coord_lnc, coord_prof)]
            members: list[dict[str, Any]] = []
            for i, ref in enumerate(d.team):
                lnc, prof = await self._check_ref(owner, ref.launcher_key, ref.profile_id,
                                                  f"team[{i}]")
                checked.append((lnc, prof))
                members.append({
                    "launcher_key": ref.launcher_key, "profile_id": ref.profile_id,
                    "machine": lnc.machine, "domain": prof["domain"], "role": prof["role"],
                    "kind": prof.get("kind"), "description": prof.get("description", ""),
                })
            busy = [
                f"{lnc.machine}/{prof['id']} ({lnc.running.get(prof['id'], 0)} of"
                f" {prof['max_instances']} running)"
                for lnc, prof in checked
                if lnc.running.get(prof["id"], 0) >= prof["max_instances"]
            ]
            if busy:
                raise ToolError(ErrorCode.NO_FREE_SLOT, "busy: " + ", ".join(busy))
            cid = new_composition_id()
            instructions = f"{d.goal}\n\nExpected result:\n{d.expected}"
            purpose = {"title": d.title, "kind": "composition", "composition_id": cid,
                       "instructions": instructions}
            b = deps.bounds
            config: dict[str, int] = {
                "idle_ttl_seconds": b.idle_ttl_seconds_max,
                "max_launched_agents": min(max(10, len(d.team) + 1), b.max_launched_agents_max),
                **d.session_config,
            }
            created = await session_create(
                deps, {"purpose": purpose, "config": config, "owner_account_id": requested_owner},
                public_base_url=public_base_url, bearer=bearer, origin=origin,
            )
            sid = created["session_id"]
            started = self.clock_ms()
            c = Composition(
                composition_id=cid, owner=owner, session_id=sid,
                creator_token_hash=hash_token(created["creator_token"]), definition=d,
                state="starting", version=1, started_at_ms=started,
                time_limit_at_ms=(None if d.time_limit_s is None
                                  else started + d.time_limit_s * 1000),
                warned_at_ms=None, ended_at_ms=None, ended_reason=None,
                coordinator={"launcher_key": d.coordinator.launcher_key,
                             "machine": coord_lnc.machine, "profile_id": d.coordinator.profile_id,
                             "launch_id": None, "participant_id": None, "status": "pending"},
                report=None,
            )
            try:
                await store.insert(c)
            except Exception:
                with contextlib.suppress(ToolError):
                    await deps.registry.delete(sid, reason="composition_coordinator_failed")
                raise
            self._live[cid] = c
            self._by_session[sid] = cid
            self._members[cid] = members
        sess = deps.registry.get(sid)
        try:
            if sess is None:
                raise ToolError(ErrorCode.SESSION_NOT_FOUND, "the session went away")
            out = await deps.launches.launch(
                sess, Principal("creator"),
                {"task": composition_brief(c, members),
                 "launcher_key": d.coordinator.launcher_key,
                 "profile_id": d.coordinator.profile_id},
                broker_url=broker_url, owner_name=await _owner_name(deps, sess),
                coordinator_of=cid,
            )
        except ToolError:
            await self._end(c, "coordinator_failed")
            raise
        async with self._lock(cid):
            if c.state != "ended":
                c.coordinator["launch_id"] = out["launch_id"]
                if c.coordinator.get("participant_id") is None:  # not joined meanwhile
                    c.coordinator["status"] = out["status"]
                await store.update(c)  # same version: the launch id completes the start
        if out["status"] == "failed":
            await self._end(c, "coordinator_failed")
            raise ToolError(ErrorCode.LAUNCHER_OFFLINE,
                            "the coordinator's machine went offline; nothing was started")
        log.debug("composition %s started (session %s, team of %d)", cid, sid, len(d.team))
        await self._event(c, "composition.started", {
            "composition_id": cid, "session_id": sid, "title": d.title,
            "coordinator": {"machine": coord_lnc.machine, "profile_id": d.coordinator.profile_id},
            "team_size": len(d.team), "end_mode": d.end_mode, "time_limit_s": d.time_limit_s,
        })
        self._arm(c)
        return {
            "composition_id": cid, "session_id": sid, "state": c.state,
            "coordinator_launch_id": out["launch_id"],
            "creator_token": created["creator_token"],
            "supervisor_token": created["supervisor_token"],
            "supervisor_token_id": created["supervisor_token_id"],
            "owner_account_id": owner_id, "expires_at": created["expires_at"],
        }

    # --- time limit ------------------------------------------------------------

    def _arm(self, c: Composition) -> None:
        """Arm the time-limit timer from the stored times: the warning at
        ``time_limit_at``, or (already warned) the end ``grace_s`` after the
        warning. Nothing while the operator paused it (the coordinator's own
        pause never stops the clock) or without a time limit."""
        if c.time_limit_at_ms is None or not c.live or c.paused_by == "operator":
            return
        loop = asyncio.get_running_loop()
        if c.warned_at_ms is None:
            delay = max(0.0, (c.time_limit_at_ms - self.clock_ms()) / 1000)
            handle = loop.call_later(delay, self._fire, self._time_warning, c.composition_id)
        else:
            end_at = c.warned_at_ms + c.definition.grace_s * 1000
            delay = max(0.0, (end_at - self.clock_ms()) / 1000)
            handle = loop.call_later(delay, self._fire, self._grace_end, c.composition_id)
        self._timers.setdefault(c.composition_id, []).append(handle)

    arm = _arm

    def _fire(self, fn: Callable[[str], Any], cid: str) -> None:
        self._spawn(fn(cid))

    def fire(self, factory: Callable[[], Any]) -> None:
        """A timer callback: run the coroutine ``factory()`` makes."""
        self._spawn(factory())

    async def _coordinator_event(self, c: Composition, kind: str, data: dict[str, Any]) -> None:
        """A session event to the composition's coordinator only."""
        pid = c.coordinator.get("participant_id")
        sess = self._deps.registry.get(c.session_id)
        if pid is None or sess is None:
            return
        try:
            await sess.emit_event(kind, data, [pid])
        except Exception:
            log.exception("could not deliver %s to the coordinator of %s", kind, c.composition_id)

    async def _time_warning(self, cid: str) -> None:
        c = self._live.get(cid)
        if c is None:
            return
        async with self._lock(cid):
            if c.state == "ended" or c.warned_at_ms is not None or c.paused_by == "operator":
                return
            now = self.clock_ms()
            c.warned_at_ms = now
            grace = c.definition.grace_s
            # Arm the grace end first: it must not depend on the DB write.
            self._cancel_timers(cid)
            self._arm(c)
            await self._save_or_retry(c)
        ends_at = iso_ms(now + grace * 1000)
        await self._coordinator_event(c, "composition.time_warning", {
            "composition_id": cid, "grace_s": grace, "ends_at": ends_at})
        await self._event(c, "composition.time_warning", {
            "composition_id": cid, "session_id": c.session_id, "grace_s": grace})

    async def _grace_end(self, cid: str) -> None:
        c = self._live.get(cid)
        if c is None or c.paused_by == "operator" or c.warned_at_ms is None:
            return
        await self._record_undeclared(c)
        await self._end(c, "time_limit")

    async def _closing_end(self, cid: str) -> None:
        c = self._live.get(cid)
        if c is None:
            return
        await self._record_undeclared(c)
        await self._end(c, "closed")

    async def _record_undeclared(self, c: Composition) -> None:
        """At an end without a delivery: record the report file, if the
        coordinator wrote one, as an undeclared partial report."""
        if c.report is not None or c.state == "ended":
            return
        try:
            meta = await self._report_meta(c, declared=False, partial=True)
        except ToolError:
            return
        async with self._lock(c.composition_id):
            if c.state == "ended" or c.report is not None:
                return
            c.report = meta
            await self._save(c)
        await self._event(c, "composition.report_delivered", self._report_data(c, meta))

    def _cancel_timers(self, cid: str) -> None:
        """Cancel the time-limit timers (warning / grace end)."""
        for handle in self._timers.pop(cid, []):
            handle.cancel()

    cancel_deadline = _cancel_timers

    def cancel_timers(self) -> list[asyncio.Task[None]]:
        """Cancel every timer and background task (shutdown); returns the
        cancelled tasks, which the caller awaits before closing the store."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        for cid in list(self._timers):
            self._cancel_timers(cid)
        for handle in self._close_timers.values():
            handle.cancel()
        self._close_timers.clear()
        for dialogue in self._dialogues.values():
            for q in dialogue.questions.values():
                if q.timer is not None:
                    q.timer.cancel()
        return tasks

    # --- shared helpers of the interventions (composition_actions) -------------

    def lock(self, cid: str) -> asyncio.Lock:
        return self._lock(cid)

    @staticmethod
    def ensure_live(c: Composition) -> None:
        """Inside the lock: the composition may have ended meanwhile."""
        if not c.live:
            raise ToolError(ErrorCode.COMPOSITION_ENDED, "the composition has ended")

    async def save(self, c: Composition) -> None:
        await self._save(c)

    async def event(self, c: Composition, kind: str, data: dict[str, Any]) -> None:
        await self._event(c, kind, data)

    async def coordinator_event(self, c: Composition, kind: str, data: dict[str, Any]) -> None:
        await self._coordinator_event(c, kind, data)

    async def record(self, c: Composition, actor: Actor, kind: str,
                     data: dict[str, Any]) -> None:
        """An audit entry (ids and numbers only)."""
        await self._require_store().add_change(c.composition_id, actor.by, kind, data)

    def dialogue(self, cid: str) -> Dialogue:
        return self._dialogues.setdefault(cid, Dialogue())

    # --- launch hooks (LaunchObserver) ----------------------------------------

    def _cid_of(self, lch: Launch) -> str | None:
        return lch.composition_id or self._by_session.get(lch.session_id)

    def on_launch_joined(self, lch: Launch, participant_id: str) -> None:
        cid = self._cid_of(lch)
        if cid is None or cid not in self._live:
            return
        self._spawn(self._launch_joined(cid, lch, participant_id))

    def on_launch_final(self, lch: Launch) -> None:
        cid = self._cid_of(lch)
        if cid is None or cid not in self._live:
            return
        self._spawn(self._launch_final(cid, lch))

    async def _launch_joined(self, cid: str, lch: Launch, participant_id: str) -> None:
        c = self._live.get(cid)
        if c is None:
            return
        async with self._lock(cid):
            if c.state == "ended":
                return
            if lch.as_coordinator and lch.composition_id == cid:
                c.coordinator["participant_id"] = participant_id
                c.coordinator["status"] = "joined"
                if c.state == "starting":
                    c.state = "running"
            await self._save(c)

    async def _launch_final(self, cid: str, lch: Launch) -> None:
        """A launch of the composition's session failed or stopped: the
        coordinator's failure ends it; the coordinator stopping after it joined
        ends an ends-by-itself composition (a stays-active one waits for the
        operator). Statuses caused by the composition's own end are ignored."""
        c = self._live.get(cid)
        if c is None:
            return
        is_coord = lch.as_coordinator and lch.composition_id == cid
        async with self._lock(cid):
            if c.state == "ended":
                return
            if is_coord:
                c.coordinator["status"] = lch.status
            await self._save(c)
        if not is_coord:
            return
        if lch.status == "failed":
            await self._end(c, "coordinator_failed")
        elif lch.status == "stopped" and c.definition.end_mode == "ends_by_itself":
            await self._end(c, "coordinator_gone")

    def on_session_ended(self, session_id: str, reason: str) -> None:
        """The composition's session ended by anything else (idle TTL,
        session_delete, account suspension or deletion): the composition ends
        ``session_ended`` (its session is not deleted again)."""
        del reason
        cid = self._by_session.get(session_id)
        c = self._live.get(cid) if cid is not None else None
        if c is not None:
            self._spawn(self._end(c, "session_ended"))

    # --- report delivery and close --------------------------------------------

    @staticmethod
    def _report_data(c: Composition, meta: ReportMeta) -> dict[str, Any]:
        return {
            "composition_id": c.composition_id, "session_id": c.session_id,
            "seq": meta.seq, "partial": meta.partial, "declared": meta.declared,
            "size": meta.size, "sha256": meta.sha256, "machine": meta.machine,
            "launcher_key": meta.launcher_key, "launch_id": meta.launch_id,
        }

    def _coordinator_launcher(self, c: Composition) -> _Launcher:
        lnc = self._deps.launchers.by_key(c.owner, str(c.coordinator.get("launcher_key")))
        if lnc is None:
            raise ToolError(ErrorCode.LAUNCHER_OFFLINE, "the coordinator's machine is offline")
        return lnc

    async def _report_meta(self, c: Composition, *, declared: bool, partial: bool) -> ReportMeta:
        """Ask the coordinator's launcher for its report file's size and
        sha256 (one ``report_info`` relay; the text is never fetched here)."""
        lnc = self._coordinator_launcher(c)
        launch_id = str(c.coordinator.get("launch_id"))
        reply = await self._deps.launchers.request(
            lnc.launcher_id, "report_info", {"launch_id": launch_id},
            timeout=self._deps.launchers.relay_timeout,
        )
        if reply.get("ok") is not True:
            reason = _REPORT_ERRORS.get(str(reply.get("error")))
            if reason is None:
                raise ToolError(ErrorCode.LAUNCHER_BAD_REPLY,
                                "the machine sent an invalid report_info answer")
            raise ToolError(ErrorCode.REPORT_MISSING, reason)
        size, sha = reply.get("size"), reply.get("sha256")
        if (isinstance(size, bool) or not isinstance(size, int)
                or not 1 <= size <= REPORT_MAX_BYTES
                or not isinstance(sha, str) or not _SHA256_RE.fullmatch(sha)):
            raise ToolError(ErrorCode.LAUNCHER_BAD_REPLY,
                            "the machine sent an invalid report_info answer")
        return ReportMeta(
            seq=(c.report.seq + 1) if c.report is not None else 1, partial=partial,
            declared=declared, size=size, sha256=sha, delivered_at_ms=self.clock_ms(),
            machine=lnc.machine, launcher_key=str(c.coordinator.get("launcher_key")),
            launch_id=launch_id,
        )

    async def deliver_report(
        self, cid: str, session_id: str, participant_token: str | None, *, partial: bool,
        origin: Origin, finish: bool = False,
    ) -> dict[str, Any]:
        """The coordinator delivered its report (written to the file its
        launcher named): record the metadata; an ends-by-itself composition
        ends ``completed``, a stays-active one moves to ``report_delivered``.
        ``finish`` ends it ``completed`` in either mode (an early end); during
        an operator's close with grace the delivery ends it ``closed``."""
        if not isinstance(finish, bool):
            raise _bad("finish must be a boolean")
        if not isinstance(session_id, str) or not session_id:
            raise _bad("session_id is required")
        if not isinstance(partial, bool):
            raise _bad("partial must be a boolean")
        # Authenticate first: state-specific errors only for a caller that
        # reaches the composition (after its end the coordinator's session and
        # token are gone, so a late delivery is composition_not_found).
        c = await self.access(cid, participant_token, origin, need="coordinator",
                              session_id=session_id)
        if c.state == "ended":
            raise ToolError(ErrorCode.COMPOSITION_ENDED, "the composition has ended")
        meta = await self._report_meta(c, declared=True, partial=partial)
        async with self._lock(cid):
            if c.state == "ended":
                raise ToolError(ErrorCode.COMPOSITION_ENDED, "the composition has ended")
            if c.report is not None:  # a concurrent delivery: keep seq strictly growing
                meta = ReportMeta(**{**meta.__dict__, "seq": c.report.seq + 1})
            c.report = meta
            if c.definition.end_mode == "stays_active":
                c.state = "report_delivered"
            await self._save(c)
        log.debug("composition %s: report %d delivered (%d bytes)", cid, meta.seq, meta.size)
        await self._event(c, "composition.report_delivered", self._report_data(c, meta))
        if c.closing_at_ms is not None:
            await self._end(c, "closed")
        elif finish or c.definition.end_mode == "ends_by_itself":
            await self._end(c, "completed")
        return {"state": c.state, "report": meta.public()}

    async def close(self, cid: str, token: str | None, origin: Origin, *,
                    grace_s: int | None = None) -> dict[str, Any]:
        """The operator closes the composition (idempotent once ended). With
        ``grace_s`` (30..3600) the coordinator gets ``composition.closing`` and
        the session ends on its delivery or after the grace; without, at once.
        Either way the report file, if any, is recorded when nothing was
        delivered."""
        if grace_s is not None and not (
                isinstance(grace_s, int) and not isinstance(grace_s, bool)
                and self.min_grace_s <= grace_s <= GRACE_MAX_S):
            raise _bad(f"grace_s must be an integer from {self.min_grace_s} to {GRACE_MAX_S}")
        c = await self.access(cid, token, origin, need="manage")
        if not c.live:
            return await self.view(c, "operator")
        if grace_s is None:
            await self._record_undeclared(c)
            await self._end(c, "closed")
            return await self.view(c, "operator")
        async with self._lock(cid):
            if c.live and c.closing_at_ms is None:
                c.closing_at_ms = self.clock_ms() + grace_s * 1000
                self._close_timers[cid] = asyncio.get_running_loop().call_later(
                    grace_s, self._fire, self._closing_end, cid)
                await self._save(c)
                await self.record(c, Actor("operator"), "close", {"grace_s": grace_s})
                closing = True
            else:
                closing = False
        if closing:
            await self._coordinator_event(c, "composition.closing", {
                "composition_id": cid, "grace_s": grace_s,
                "ends_at": iso_ms(c.closing_at_ms)})
        return await self.view(c, "operator")

    async def read_report(self, cid: str, token: str | None, origin: Origin) -> ReportBody:
        """Relay the last recorded report from the coordinator's machine
        (``report_read`` in ``REPORT_CHUNK_BYTES`` chunks), checked against
        the recorded size and sha256. Operator (creator token, owner account,
        admin) only. The text is never logged or stored."""
        c = await self.access(cid, token, origin, need="manage")
        meta = c.report
        if meta is None:
            raise ToolError(ErrorCode.REPORT_NOT_DELIVERED, "no report has been delivered yet")
        lnc = self._deps.launchers.by_key(c.owner, meta.launcher_key)
        if lnc is None:
            raise ToolError(ErrorCode.LAUNCHER_OFFLINE, "the coordinator's machine is offline")
        bad = ToolError(ErrorCode.LAUNCHER_BAD_REPLY, "the machine sent an invalid report chunk")
        changed = ToolError(ErrorCode.REPORT_CHANGED,
                            "the report on the machine changed since it was delivered")
        data = bytearray()
        for _ in range(meta.size // REPORT_CHUNK_BYTES + 2):
            reply = await self._deps.launchers.request(
                lnc.launcher_id, "report_read",
                {"launch_id": meta.launch_id, "offset": len(data),
                 "length": REPORT_CHUNK_BYTES},
                timeout=self._deps.launchers.relay_timeout,
            )
            if reply.get("ok") is not True:
                if str(reply.get("error")) in _REPORT_ERRORS:
                    raise changed
                raise bad
            raw, eof = reply.get("data_b64"), reply.get("eof")
            if not isinstance(raw, str) or not isinstance(eof, bool):
                raise bad
            try:
                chunk = base64.b64decode(raw, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise bad from exc
            if len(chunk) > REPORT_CHUNK_BYTES or len(data) + len(chunk) > meta.size:
                raise bad
            data += chunk
            if eof:
                break
            if not chunk:
                raise bad
        else:
            raise bad
        if len(data) != meta.size or hashlib.sha256(data).hexdigest() != meta.sha256:
            raise changed
        log.debug("composition %s: report %d relayed (%d bytes)", cid, meta.seq, meta.size)
        return ReportBody(bytes(data), meta)

    # --- startup and retention -------------------------------------------------

    async def recover_on_startup(self) -> int:
        """Every composition still live in the DB lost its session with the
        restart (composed sessions are ephemeral): mark it ended
        ``broker_restarted``. Returns the count."""
        if self.store is None:
            return 0
        count = 0
        for c in await self.store.live():
            c.state = "ended"
            c.ended_at_ms = self.clock_ms()
            c.ended_reason = "broker_restarted"
            c.version += 1
            await self.store.update(c)
            await self._event(c, "composition.ended", {
                "composition_id": c.composition_id, "session_id": c.session_id,
                "reason": "broker_restarted",
                "report_seq": None if c.report is None else c.report.seq,
            })
            count += 1
        if count:
            log.info("%d composition(s) ended by the restart", count)
        return count

    async def prune(self) -> int:
        """Forget the compositions ended more than ``retention_days`` ago (and
        retry the writes that failed)."""
        if self.store is None:
            return 0
        await self.flush_unsaved()
        return await self.store.prune(self.clock_ms() - self.retention_days * _DAY_MS)

    # --- the single end path ---------------------------------------------------

    async def _end(self, c: Composition, reason: str) -> None:
        """End ``c`` once: mark it ended (under its lock, before anything
        else), then delete its session (stopping every launched agent) and
        record ``composition.ended``. Idempotent."""
        cid = c.composition_id
        async with self._lock(cid):
            if c.state == "ended":
                return
            c.state = "ended"
            c.ended_at_ms = self.clock_ms()
            c.ended_reason = reason
            self._cancel_timers(cid)
            close_timer = self._close_timers.pop(cid, None)
            if close_timer is not None:
                close_timer.cancel()
            # The end must not depend on the DB write (retried if it fails).
            await self._save_or_retry(c)
            # Pending questions are answered "cancelled" (never a yes) while the
            # coordinator is still in the session; the dialogue goes with them.
            await cancel_questions(self, c)
            self._live.pop(cid, None)
            self._by_session.pop(c.session_id, None)
            self._members.pop(cid, None)
        session_reason = SESSION_END_REASONS.get(reason)
        if session_reason is not None and self._deps.registry.get(c.session_id) is not None:
            with contextlib.suppress(ToolError):
                await self._deps.registry.delete(c.session_id, reason=session_reason)
        log.debug("composition %s ended (%s)", cid, reason)
        await self._event(c, "composition.ended", {
            "composition_id": cid, "session_id": c.session_id, "reason": reason,
            "report_seq": None if c.report is None else c.report.seq,
        })
        self._locks.pop(cid, None)
        self._conds.pop(cid, None)

    # Last in the class: the name shadows the builtin in the class namespace.
    async def list(
        self, owner: str, state: str, *, role: Role = "operator",
    ) -> dict[str, Any]:
        """``owner``'s compositions (``state``: live, ended or all), newest first."""
        store = self._require_store()
        if state not in ("live", "ended", "all"):
            raise _bad("state must be live, ended or all")
        out = []
        for row in await store.list_for(owner, state):
            c = self._live.get(row.composition_id, row)
            out.append(await self.view(c, role))
        return {"compositions": out}
