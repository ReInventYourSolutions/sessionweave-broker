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
import contextlib
import hmac
import logging
import math
import os
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal

from sessionweave.access import Principal, admin_matches, hash_token
from sessionweave.account_events import Origin
from sessionweave.accounts import TOKEN_PREFIX as ACCOUNT_TOKEN_PREFIX
from sessionweave.compositions import (
    CID_RE,
    Composition,
    CompositionStore,
    LiveExtras,
    composition_brief,
    new_composition_id,
    now_ms,
    validate_composition,
)
from sessionweave.config import composition_settings
from sessionweave.errors import NETWORK_NOT_APPROVED_MESSAGE, ErrorCode, ToolError
from sessionweave.launchers import OPEN_OWNER

if TYPE_CHECKING:
    from sessionweave.launchers import _Launcher
    from sessionweave.launches import Launch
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
            return "open" if c.owner == OPEN_OWNER else None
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
                return "coordinator" if pid == c.coordinator.get("participant_id") else "member"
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
            out.append({
                "launcher_key": ref.launcher_key, "profile_id": ref.profile_id,
                "machine": machine,
                "launch_id": None if member is None else member.launch_id,
                "participant_id": None if member is None else member.participant_id,
                "status": _launch_status(member, "not_launched"),
            })
        return out

    def _brief(self, c: Composition) -> str:
        members = self._members.get(c.composition_id)
        if members is None:
            members = [{"launcher_key": r.launcher_key, "profile_id": r.profile_id}
                       for r in c.definition.team]
        return composition_brief(c, members)

    def live_extras(self, c: Composition) -> LiveExtras:
        """The RAM-only questions and alerts of a live composition (B7)."""
        del c
        return LiveExtras([], [])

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
            time_limit_at_ms=None if d.time_limit_s is None else started + d.time_limit_s * 1000,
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
                c.coordinator["status"] = out["status"]
                await store.update(c)  # same version: the launch id completes the start
        if out["status"] == "failed":
            await self._end(c, "coordinator_failed")
            raise ToolError(ErrorCode.LAUNCHER_OFFLINE,
                            "the coordinator's machine went offline; nothing was started")
        log.info("composition %s started (session %s, team of %d)", cid, sid, len(d.team))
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

    def _arm(self, c: Composition) -> None:
        """Arm the time-limit timers (B4)."""
        del c

    def _cancel_timers(self, cid: str) -> None:
        for handle in self._timers.pop(cid, []):
            handle.cancel()

    def cancel_timers(self) -> None:
        """Cancel every timer (shutdown)."""
        for cid in list(self._timers):
            self._cancel_timers(cid)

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
            if lch.as_coordinator and lch.launch_id == c.coordinator.get("launch_id"):
                c.coordinator["participant_id"] = participant_id
                c.coordinator["status"] = "joined"
                if c.state == "starting":
                    c.state = "running"
            await self._save(c)

    async def _launch_final(self, cid: str, lch: Launch) -> None:
        c = self._live.get(cid)
        if c is None:
            return
        is_coord = lch.as_coordinator and lch.launch_id == c.coordinator.get("launch_id")
        async with self._lock(cid):
            if c.state == "ended":
                return
            if is_coord:
                c.coordinator["status"] = lch.status
            await self._save(c)
        if is_coord and lch.status == "failed":
            await self._end(c, "coordinator_failed")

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
            await self._save(c)
            self._live.pop(cid, None)
            self._by_session.pop(c.session_id, None)
            self._members.pop(cid, None)
        session_reason = SESSION_END_REASONS.get(reason)
        if session_reason is not None and self._deps.registry.get(c.session_id) is not None:
            with contextlib.suppress(ToolError):
                await self._deps.registry.delete(c.session_id, reason=session_reason)
        log.info("composition %s ended (%s)", cid, reason)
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
