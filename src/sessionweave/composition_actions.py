"""Interventions on a live composition, by its coordinator and/or its operator.

One module so the access rules live in one place: every function starts with
``CompositionManager.actor`` (who may act: the composition's coordinator, by
its participant token, and/or its operator: creator token, owner account,
admin), runs under the composition's lock (so it cannot interleave with the
end), records an audit entry (ids and numbers only, never text) and emits
the account and session events of the protocol.

- Team (B6): ``member_stop``, ``member_restart``, ``member_replace``, ``order``.
- Dialogue (B7): ``ask``, ``answer``, ``alert``.
- Course (B8): ``extend``, ``update``, ``pause``, ``resume``.

REST routes, MCP tools and the CLI call these same functions.
"""
from __future__ import annotations

import asyncio
import collections
import dataclasses
import functools
import logging
import re
import secrets
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from sessionweave.access import Principal
from sessionweave.account_events import Origin
from sessionweave.compositions import (
    TIME_LIMIT_MAX_S,
    Composition,
    iso_ms,
    validate_composition,
)
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.launchers import _ID_RE, _KEY_RE
from sessionweave.launches import TASK_MAX_BYTES
from sessionweave.supervisor import (
    SupervisorRequestError,
    new_note,
    parse_supervisor_request,
)

if TYPE_CHECKING:
    from sessionweave.composer import Actor, CompositionManager
    from sessionweave.launches import Launch
    from sessionweave.session import Session

log = logging.getLogger(__name__)

TEAM = "team"
REASON_MAX_CHARS = 200
ORDER_KINDS = ("note", "redirect", "halt", "continue")
# Dialogue bounds (B7).
QUESTION_MAX_BYTES = 4096
ANSWER_MAX_BYTES = 4096
OPTIONS_MAX = 8
OPTION_MAX_CHARS = 200
QUESTION_TIMEOUT_DEFAULT_S = 3600
QUESTION_TIMEOUT_MAX_S = 86400
QUESTIONS_PENDING_MAX = 3
QUESTIONS_PER_HOUR = 20
ALERT_MAX_BYTES = 2048
ALERTS_PER_HOUR = 10
ALERTS_KEPT = 20
ALERT_LEVELS = ("info", "warning", "problem")
# Course bounds (B8).
EXTEND_MIN_S = 60
EXTEND_MAX_S = 3600
MAX_EXTENSIONS_DEFAULT = 3
UPDATE_FIELDS = ("goal", "expected", "end")
_QID_RE = re.compile(r"^q_[0-9a-f]{12}$")


def _bad(message: str) -> ToolError:
    return ToolError(ErrorCode.INVALID_REQUEST, message)


def _utf8_len(v: str) -> int | None:
    try:
        return len(v.encode("utf-8"))
    except UnicodeEncodeError:
        return None


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _who(actor: Actor) -> str:
    """The audit/event ``by`` of an actor."""
    return actor.by


def _no_launch() -> ToolError:
    return ToolError(ErrorCode.LAUNCH_NOT_FOUND, "no such team member in this composition")


# --- team (B6) -------------------------------------------------------------------


def _members(mgr: CompositionManager, c: Composition) -> list[Launch]:
    """The launches of the composition's session other than the coordinator's."""
    coord = c.coordinator.get("launch_id")
    return [lch for lch in mgr._deps.launches.launches_for(c.session_id)
            if lch.launch_id != coord and not lch.as_coordinator]


def _member(mgr: CompositionManager, c: Composition, target: Any) -> Launch:
    """A member launch by launch id or participant id (the newest launch of
    that participant); the coordinator or another session's launch is
    LAUNCH_NOT_FOUND."""
    if not isinstance(target, str) or not target:
        raise _no_launch()
    found = [lch for lch in _members(mgr, c)
             if target in (lch.launch_id, lch.participant_id)]
    if not found:
        raise _no_launch()
    return found[-1]


def _session(mgr: CompositionManager, c: Composition) -> Session:
    sess = mgr._deps.registry.get(c.session_id)
    if sess is None:
        raise ToolError(ErrorCode.COMPOSITION_ENDED, "the composition's session has ended")
    return sess


async def _stop(mgr: CompositionManager, c: Composition, lch: Launch, actor: Actor,
                reason: str | None) -> str:
    """Stop one member: remove a joined one (its launch stops with it), fail
    and stop a launch not yet joined. Returns the launch's status."""
    stopped_by = f"stopped_by_{'coordinator' if actor.is_coordinator else 'operator'}"
    if lch.status == "joined" and lch.participant_id is not None:
        sess = _session(mgr, c)
        halt = f"{stopped_by.replace('_', ' ')}" + (f": {reason}" if reason else "")
        try:
            await sess.remove_participant(lch.participant_id, halt_message=halt)
        except ToolError as exc:
            if exc.code is not ErrorCode.PARTICIPANT_NOT_FOUND:
                raise
    elif lch.status in ("pending", "started"):
        mgr._deps.launches.stop(c.session_id, lch.launch_id, stopped_by)
    return lch.status


_ERROR_RE = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")


async def _member_changed(
    mgr: CompositionManager, c: Composition, actor: Actor, action: str, old: Launch,
    new_launch_id: str | None, profile_id: str, machine: str | None,
    error: str | None = None,
) -> None:
    data: dict[str, Any] = {"launch_id": old.launch_id}
    if action != "stop":
        data["new_launch_id"] = new_launch_id
        data["profile_id"] = profile_id
    if error is not None:
        data["error"] = error if _ERROR_RE.match(error) else "launch_failed"
    await mgr.record(c, actor, f"member_{action}", data)
    await mgr.event(c, "composition.member_changed", {
        "composition_id": c.composition_id, "session_id": c.session_id, "by": _who(actor),
        "action": action, "launch_id": old.launch_id, "new_launch_id": new_launch_id,
        "profile_id": profile_id, "machine": machine,
    })
    if not actor.is_coordinator:
        await mgr.coordinator_event(c, "composition.member_stopped", {
            "composition_id": c.composition_id, "launch_id": old.launch_id,
            "by": _who(actor)})


def _reason(reason: Any) -> str | None:
    if reason is None:
        return None
    if not isinstance(reason, str) or len(reason) > REASON_MAX_CHARS or not reason.isprintable():
        raise _bad(f"reason must be at most {REASON_MAX_CHARS} printable characters")
    return reason or None


def _task(task: Any) -> str | None:
    if task is None:
        return None
    if not isinstance(task, str) or not task.strip():
        raise _bad("task must be a non-empty string")
    size = _utf8_len(task)
    if size is None or size > TASK_MAX_BYTES:
        raise _bad("task must be at most 16 KiB of UTF-8")
    return task


async def member_stop(mgr: CompositionManager, cid: str, launch_id: str, token: str | None,
                      origin: Origin, *, reason: str | None = None) -> dict[str, Any]:
    """Stop a team member (coordinator or operator)."""
    why = _reason(reason)
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        lch = _member(mgr, c, launch_id)
        _coordinator_budget(mgr, c, actor)
        status = await _stop(mgr, c, lch, actor, why)
        await _member_changed(mgr, c, actor, "stop", lch, None, lch.profile_id, lch.machine)
        await mgr.save(c)
    return {"launch_id": lch.launch_id, "status": status}


async def _relaunch(mgr: CompositionManager, c: Composition, actor: Actor, lch: Launch,
                    action: str, body: dict[str, Any]) -> dict[str, Any]:
    """Stop ``lch``, wait (``relaunch_wait_s``) until its machine confirmed
    the stop (so its slot is free there), then launch ``body`` (as the
    session's creator: the usual slot and owner-machine rules apply) and wait
    as long for the launcher's first answer.

    - The old agent still stopping after the wait: 409 ``member_still_stopping``
      (retryable); only the stop is recorded, no relaunch is sent.
    - The new launch refused (by the broker, or by the launcher with
      ``launch_result failed``): that error is answered and recorded with the
      new launch id; the stop is not undone.
    """
    from sessionweave.tools import _owner_name

    profile_id = str(body["profile_id"])
    await _stop(mgr, c, lch, actor, None)
    launches = mgr._deps.launches
    if not await launches.wait_stopped(lch, mgr.relaunch_wait_s):
        await _member_changed(mgr, c, actor, "stop", lch, None, lch.profile_id, lch.machine)
        await mgr.save(c)
        raise ToolError(ErrorCode.MEMBER_STILL_STOPPING,
                        "the member was stopped but its machine has not confirmed it yet;"
                        " nothing was relaunched: retry in a few seconds")
    sess = _session(mgr, c)
    # The same profile keeps an ``always`` override and who set it (an
    # operator's ``always`` survives a restart; ``auto`` never carries over);
    # another profile starts at ``definition`` (unless the operator recorded
    # ``always`` for it in this session: LaunchManager.launch).
    carry = (lch.approval_mode, lch.approval_mode_by) \
        if profile_id == lch.profile_id and lch.approval_mode == "always" else None
    try:
        out = await launches.launch(
            sess, Principal("creator"), body, broker_url=mgr.broker_url,
            owner_name=await _owner_name(mgr._deps, sess), approval_override=carry)
    except ToolError as exc:
        await _member_changed(mgr, c, actor, action, lch, None, profile_id, None,
                              error=exc.code.value)
        await mgr.save(c)
        raise
    new = launches.get(out["launch_id"])
    status = out["status"]
    if new is not None:
        status = await launches.wait_settled(new, mgr.relaunch_wait_s)
    if status == "failed":
        error = (new.error if new is not None else None) or "launch_failed"
        await _member_changed(mgr, c, actor, action, lch, out["launch_id"], profile_id,
                              out.get("machine"), error=error)
        await mgr.save(c)
        code = ErrorCode.NO_FREE_SLOT if error == "no_free_slot" else (
            ErrorCode.LAUNCHER_OFFLINE if error == "launcher_offline"
            else ErrorCode.LAUNCH_FAILED)
        raise ToolError(code, f"the member was stopped but its new launch failed ({error})")
    out = launches.status(c.session_id, out["launch_id"]) if new is not None else out
    await _member_changed(mgr, c, actor, action, lch, out["launch_id"], profile_id,
                          out.get("machine"))
    await mgr.save(c)
    return {"stopped": lch.launch_id, "launch": out}


async def member_restart(mgr: CompositionManager, cid: str, launch_id: str, token: str | None,
                         origin: Origin, *, task: str | None = None) -> dict[str, Any]:
    """Stop a member and launch the same agent again, with ``task`` or its
    original task."""
    new_task = _task(task)
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        lch = _member(mgr, c, launch_id)
        _coordinator_budget(mgr, c, actor)
        body: dict[str, Any] = {"task": new_task or lch.task, "profile_id": lch.profile_id}
        if lch.launcher_key is not None:
            body["launcher_key"] = lch.launcher_key
        else:
            body["launcher_id"] = lch.launcher_id
        return await _relaunch(mgr, c, actor, lch, "restart", body)


async def member_replace(
    mgr: CompositionManager, cid: str, launch_id: str, token: str | None, origin: Origin, *,
    launcher_key: str, profile_id: str, task: str | None = None,
) -> dict[str, Any]:
    """Stop a member and launch another agent of the owner's machines in its
    place, with ``task`` or the member's original task."""
    if not isinstance(launcher_key, str) or not _KEY_RE.match(launcher_key):
        raise _bad("launcher_key must be 'lk_' and 32 lowercase hex characters")
    if not isinstance(profile_id, str) or not _ID_RE.fullmatch(profile_id):
        raise _bad("profile_id must be 1-64 chars of [A-Za-z0-9._-]")
    new_task = _task(task)
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        lch = _member(mgr, c, launch_id)
        _coordinator_budget(mgr, c, actor)
        body = {"task": new_task or lch.task, "launcher_key": launcher_key,
                "profile_id": profile_id}
        return await _relaunch(mgr, c, actor, lch, "replace", body)


def _joined_members(mgr: CompositionManager, c: Composition) -> list[str]:
    """Participant ids of the joined members (newest launch per participant)."""
    pids: list[str] = []
    for lch in _members(mgr, c):
        if lch.status == "joined" and lch.participant_id and lch.participant_id not in pids:
            pids.append(lch.participant_id)
    return pids


async def order(mgr: CompositionManager, cid: str, token: str | None, origin: Origin,
                body: dict[str, Any]) -> dict[str, Any]:
    """An order (note, redirect, halt, continue) to one member or the team."""
    if not isinstance(body, dict):
        raise _bad("the body must be an object")
    if any(k not in ("kind", "target", "message") for k in body):
        raise _bad("unknown keys in the body; allowed: kind, target, message")
    if body.get("kind") not in ORDER_KINDS:
        raise _bad(f"kind must be one of {list(ORDER_KINDS)}")
    target = body.get("target")
    try:
        parse_supervisor_request({**body, "target": "all"})
    except SupervisorRequestError as exc:
        raise _bad(str(exc)) from None
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    key = f"coordinator:{c.session_id}" if actor.is_coordinator else c.session_id
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        if target == TEAM:
            pids = _joined_members(mgr, c)
            targets = [lch.launch_id for lch in _members(mgr, c)
                       if lch.status == "joined" and lch.participant_id in pids]
        else:
            lch = _member(mgr, c, target)
            if lch.status != "joined" or lch.participant_id is None:
                raise _bad("that member has not joined (yet): nothing to order")
            pids, targets = [lch.participant_id], [lch.launch_id]
        if not mgr.order_limiter.try_acquire(key, "" if actor.is_coordinator else origin.ip):
            raise ToolError(ErrorCode.RATE_LIMITED, "too many orders; retry later")
        sess = _session(mgr, c)
        notes = []
        for pid in pids:
            note = new_note(str(body["kind"]), pid, body.get("message"))
            out = await sess.post_order(note)
            notes.append({"participant_id": pid, "note_id": out["note_id"]})
        await mgr.record(c, actor, "order", {"order_kind": str(body["kind"]),
                                             "targets": targets[:64]})
        await mgr.save(c)
    return {"notes": notes}


# --- dialogue (B7) ----------------------------------------------------------------


@dataclass
class Question:
    question_id: str
    text: str
    options: list[str]
    asked_at_ms: int
    expires_at_ms: int
    timer: asyncio.TimerHandle | None = field(default=None, repr=False)

    def public(self) -> dict[str, Any]:
        return {"question_id": self.question_id, "text": self.text,
                "options": list(self.options), "asked_at": iso_ms(self.asked_at_ms),
                "expires_at": iso_ms(self.expires_at_ms)}


@dataclass
class Dialogue:
    """The RAM-only questions and alerts of one live composition."""

    questions: dict[str, Question] = field(default_factory=dict)
    alerts: collections.deque[dict[str, Any]] = field(
        default_factory=lambda: collections.deque(maxlen=ALERTS_KEPT))
    alert_times: collections.deque[int] = field(default_factory=collections.deque)
    ask_times: collections.deque[int] = field(default_factory=collections.deque)


def _text(v: Any, name: str, limit: int, *, required: bool = True) -> str | None:
    if v is None and not required:
        return None
    size = _utf8_len(v) if isinstance(v, str) else None
    if size is None or not 0 < size <= limit or not v.strip():
        raise _bad(f"{name} must be non-empty UTF-8 text of at most {limit} bytes")
    return str(v)


async def ask(mgr: CompositionManager, cid: str, token: str | None, origin: Origin, *,
              text: str, options: list[str] | None = None,
              timeout_s: int | None = None) -> dict[str, Any]:
    """The coordinator asks the operator; the answer (or ``timed_out`` /
    ``cancelled``, never an implicit yes) arrives as ``composition.answer``."""
    question = _text(text, "text", QUESTION_MAX_BYTES)
    opts = [] if options is None else options
    if not isinstance(opts, list) or len(opts) > OPTIONS_MAX or not all(
            isinstance(o, str) and 0 < len(o.strip()) and len(o) <= OPTION_MAX_CHARS
            and o.isprintable() for o in opts):
        raise _bad(f"options must be at most {OPTIONS_MAX} non-empty strings of at most"
                   f" {OPTION_MAX_CHARS} characters")
    timeout = QUESTION_TIMEOUT_DEFAULT_S if timeout_s is None else timeout_s
    if not (_is_int(timeout) and mgr.min_question_s <= timeout <= QUESTION_TIMEOUT_MAX_S):
        raise _bad(f"timeout_s must be an integer from {mgr.min_question_s}"
                   f" to {QUESTION_TIMEOUT_MAX_S}")
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        dialogue = mgr.dialogue(cid)
        if len(dialogue.questions) >= QUESTIONS_PENDING_MAX:
            raise ToolError(ErrorCode.COMPOSITION_LIMIT,
                            f"at most {QUESTIONS_PENDING_MAX} pending questions")
        now = mgr.clock_ms()
        while dialogue.ask_times and dialogue.ask_times[0] <= now - 3_600_000:
            dialogue.ask_times.popleft()
        if len(dialogue.ask_times) >= QUESTIONS_PER_HOUR:
            raise ToolError(ErrorCode.COMPOSITION_LIMIT,
                            f"at most {QUESTIONS_PER_HOUR} questions per hour")
        dialogue.ask_times.append(now)
        q = Question("q_" + secrets.token_hex(6), str(question), list(opts), now,
                     now + timeout * 1000)
        q.timer = asyncio.get_running_loop().call_later(
            timeout, mgr.fire,
            functools.partial(_resolve, mgr, cid, q.question_id, "timed_out", None, None))
        dialogue.questions[q.question_id] = q
        await mgr.record(c, actor, "question", {"question_id": q.question_id})
        await mgr.save(c)
    await mgr.event(c, "composition.question", {
        "composition_id": cid, "session_id": c.session_id, "question_id": q.question_id,
        "expires_at": iso_ms(q.expires_at_ms)})
    return {"question_id": q.question_id, "expires_at": iso_ms(q.expires_at_ms)}


async def _resolve(mgr: CompositionManager, cid: str, qid: str, status: str,
                   answer_text: str | None, option: int | None) -> bool:
    """Resolve a pending question once; the coordinator gets
    ``composition.answer``. False when it was no longer pending."""
    c = mgr._live.get(cid)
    dialogue = mgr._dialogues.get(cid)
    if c is None or dialogue is None:
        return False
    q = dialogue.questions.pop(qid, None)
    if q is None:
        return False
    if q.timer is not None:
        q.timer.cancel()
    await mgr.coordinator_event(c, "composition.answer", {
        "composition_id": cid, "question_id": qid, "status": status,
        "answer": answer_text if status == "answered" else None,
        "option": option if status == "answered" else None,
    })
    return True


async def cancel_questions(mgr: CompositionManager, c: Composition) -> None:
    """At the end: every pending question is ``cancelled`` (before the
    session goes away), and the dialogue is dropped."""
    dialogue = mgr._dialogues.get(c.composition_id)
    if dialogue is None:
        return
    for qid in list(dialogue.questions):
        await _resolve(mgr, c.composition_id, qid, "cancelled", None, None)
    mgr._dialogues.pop(c.composition_id, None)


async def answer(mgr: CompositionManager, cid: str, question_id: str, token: str | None,
                 origin: Origin, *, answer: str | None = None,
                 option: int | None = None) -> dict[str, Any]:
    """The operator answers a pending question."""
    text = _text(answer, "answer", ANSWER_MAX_BYTES, required=False)
    if option is not None and not _is_int(option):
        raise _bad("option must be an integer (the index of one of the options)")
    if text is None and option is None:
        raise _bad("give answer, option or both")
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"operator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        q = mgr.dialogue(cid).questions.get(question_id) if isinstance(
            question_id, str) and _QID_RE.match(question_id) else None
        if q is None:
            raise ToolError(ErrorCode.QUESTION_NOT_FOUND,
                            "no such pending question (answered, timed out or cancelled)")
        if option is not None and not 0 <= option < len(q.options):
            raise _bad("option is not the index of one of the question's options")
        await _resolve(mgr, cid, q.question_id, "answered", text, option)
        await mgr.record(c, actor, "answer", {"question_id": q.question_id, "option": option})
        await mgr.save(c)
    return {"question_id": q.question_id, "status": "answered"}


async def alert(mgr: CompositionManager, cid: str, token: str | None, origin: Origin, *,
                level: str, text: str) -> dict[str, Any]:
    """The coordinator warns the operator (``problem`` alerts are mailed)."""
    if level not in ALERT_LEVELS:
        raise _bad(f"level must be one of {list(ALERT_LEVELS)}")
    body = _text(text, "text", ALERT_MAX_BYTES)
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        dialogue = mgr.dialogue(cid)
        now = mgr.clock_ms()
        while dialogue.alert_times and dialogue.alert_times[0] <= now - 3_600_000:
            dialogue.alert_times.popleft()
        if len(dialogue.alert_times) >= ALERTS_PER_HOUR:
            raise ToolError(ErrorCode.COMPOSITION_LIMIT,
                            f"at most {ALERTS_PER_HOUR} alerts per hour")
        dialogue.alert_times.append(now)
        alert_id = "al_" + secrets.token_hex(6)
        dialogue.alerts.append({"alert_id": alert_id, "level": level, "text": body,
                                "at": iso_ms(now)})
        await mgr.record(c, actor, "alert", {"alert_id": alert_id, "level": level})
        await mgr.save(c)
    await mgr.event(c, "composition.alert", {
        "composition_id": cid, "session_id": c.session_id, "alert_id": alert_id,
        "level": level})
    return {"alert_id": alert_id}


# --- course (B8) ------------------------------------------------------------------


async def extend(mgr: CompositionManager, cid: str, token: str | None, origin: Origin, *,
                 add_s: int) -> dict[str, Any]:
    """Move the time limit later by ``add_s`` (60..3600) seconds; the total
    stays at most 86400 s; the coordinator may extend at most
    ``max_extensions`` times (``extensions_used`` counts its extensions)."""
    if not (_is_int(add_s) and EXTEND_MIN_S <= add_s <= EXTEND_MAX_S):
        raise _bad(f"add_s must be an integer from {EXTEND_MIN_S} to {EXTEND_MAX_S}")
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        d = c.definition
        if d.time_limit_s is None or c.time_limit_at_ms is None:
            raise _bad("this composition has no time limit to extend")
        if c.closing_at_ms is not None:
            raise _bad("the composition is closing")
        if d.time_limit_s + add_s > TIME_LIMIT_MAX_S:
            raise ToolError(ErrorCode.COMPOSITION_LIMIT,
                            f"the time limit can be at most {TIME_LIMIT_MAX_S} s in total")
        if actor.is_coordinator and c.extensions_used >= mgr.max_extensions:
            raise ToolError(ErrorCode.COMPOSITION_LIMIT,
                            f"at most {mgr.max_extensions} extensions by the coordinator")
        c.definition = dataclasses.replace(d, time_limit_s=d.time_limit_s + add_s)
        c.time_limit_at_ms += add_s * 1000
        if actor.is_coordinator:
            c.extensions_used += 1
        c.warned_at_ms = None  # a pending grace end is cancelled; a new warning comes
        mgr.cancel_deadline(cid)
        mgr.arm(c)
        await mgr.record(c, actor, "extend", {"add_s": add_s,
                                              "time_limit_at": c.time_limit_at_ms,
                                              "extensions_used": c.extensions_used})
        await mgr.save(c)
    limit_at = iso_ms(c.time_limit_at_ms)
    await mgr.coordinator_event(c, "composition.extended", {
        "composition_id": cid, "time_limit_at": limit_at, "by": _who(actor)})
    await mgr.event(c, "composition.extended", {
        "composition_id": cid, "session_id": c.session_id, "by": _who(actor), "add_s": add_s,
        "time_limit_at": limit_at, "extensions_used": c.extensions_used})
    return await mgr.view(c, "operator")


def _coordinator_budget(mgr: CompositionManager, c: Composition, actor: Actor) -> None:
    """The coordinator's update/pause/resume post orders to the team: they
    draw on its order budget (the same key as ``order``)."""
    if actor.is_coordinator and not mgr.order_limiter.try_acquire(
            f"coordinator:{c.session_id}", ""):
        raise ToolError(ErrorCode.RATE_LIMITED, "too many orders; retry later")


def _purpose(c: Composition) -> dict[str, Any]:
    d = c.definition
    return {"title": d.title, "kind": "composition", "composition_id": c.composition_id,
            "instructions": f"{d.goal}\n\nExpected result:\n{d.expected}"}


async def update(mgr: CompositionManager, cid: str, token: str | None, origin: Origin,
                 changes: dict[str, Any]) -> dict[str, Any]:
    """Change the goal, the expected result or (operator only) the end
    condition. The coordinator can never change how the session completes:
    its ``end`` is refused (``permission_denied``)."""
    if not isinstance(changes, dict) or not changes:
        raise _bad("give at least one of goal, expected, end")
    if any(k not in UPDATE_FIELDS for k in changes):
        raise _bad("unknown keys; allowed: goal, expected, end")
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    if actor.is_coordinator and "end" in changes:
        raise ToolError(ErrorCode.PERMISSION_DENIED,
                        "only the operator may change the end condition (mode, time limit,"
                        " grace); the coordinator may extend the time limit")
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        _coordinator_budget(mgr, c, actor)
        merged = c.definition.to_json()
        merged.update(changes)
        d = validate_composition(merged, min_time_limit_s=mgr.min_time_limit_s,
                                 min_grace_s=mgr.min_grace_s)
        fields = [f for f in UPDATE_FIELDS if f in changes]
        old = c.definition
        c.definition = d
        c.definition_revision += 1
        if "end" in changes and (d.time_limit_s, d.grace_s, d.end_mode) != (
                old.time_limit_s, old.grace_s, old.end_mode):
            mgr.cancel_deadline(cid)
            c.warned_at_ms = None
            c.time_limit_at_ms = None if d.time_limit_s is None else (
                c.started_at_ms + d.time_limit_s * 1000 + c.paused_total_ms)
            mgr.arm(c)
        sess = _session(mgr, c)
        if "goal" in changes or "expected" in changes:
            await sess.update_purpose(None, _purpose(c))
        message = (f"The session's {', '.join(_FIELD_NAMES[f] for f in fields)} changed"
                   f" (revision {c.definition_revision}): read the session purpose")
        for pid in _joined_members(mgr, c):
            await sess.post_order(new_note("note", pid, message))
        await mgr.record(c, actor, "update", {"fields": fields,
                                              "definition_revision": c.definition_revision})
        await mgr.save(c)
    await mgr.coordinator_event(c, "composition.updated", {
        "composition_id": cid, "definition_revision": c.definition_revision,
        "fields": fields, "by": _who(actor)})
    await mgr.event(c, "composition.updated", {
        "composition_id": cid, "session_id": c.session_id, "by": _who(actor),
        "definition_revision": c.definition_revision, "fields": fields})
    return await mgr.view(c, "operator")


_FIELD_NAMES = {"goal": "goal", "expected": "expected result", "end": "end condition"}


def _pause_targets(mgr: CompositionManager, c: Composition, paused_by: str) -> list[str]:
    """Who a pause halts: every member; the coordinator too when the
    operator paused."""
    pids = _joined_members(mgr, c)
    coord = c.coordinator.get("participant_id")
    if paused_by == "operator" and isinstance(coord, str):
        sess = mgr._deps.registry.get(c.session_id)
        if sess is not None and coord in sess._participants:
            pids.append(coord)
    return pids


async def pause(mgr: CompositionManager, cid: str, token: str | None,
                origin: Origin) -> dict[str, Any]:
    """Halt the team (and, when the operator pauses, the coordinator). Only
    the operator's pause stops the time-limit clock: the coordinator's own
    pause never moves its deadline (its only time lever is the bounded
    ``extend``). A paused composition is returned unchanged."""
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    paused_by = "coordinator" if actor.is_coordinator else "operator"
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        if c.paused_by == "operator" or c.paused_by == paused_by:
            return await mgr.view(c, "operator")
        _coordinator_budget(mgr, c, actor)
        # The operator may take over the coordinator's pause: it then halts the
        # coordinator too and stops the clock from now on.
        upgrade = c.paused_by == "coordinator"
        c.paused_by, c.paused_at_ms = paused_by, mgr.clock_ms()
        if paused_by == "operator":
            mgr.cancel_deadline(cid)
        sess = _session(mgr, c)
        targets = _pause_targets(mgr, c, paused_by)
        if upgrade:
            targets = [p for p in targets if p == c.coordinator.get("participant_id")]
        for pid in targets:
            await sess.post_order(new_note("halt", pid, f"paused by the {paused_by}"))
        await mgr.record(c, actor, "pause", {})
        await mgr.save(c)
    await mgr.event(c, "composition.paused", {
        "composition_id": cid, "session_id": c.session_id, "by": _who(actor)})
    return await mgr.view(c, "operator")


async def resume(mgr: CompositionManager, cid: str, token: str | None,
                 origin: Origin) -> dict[str, Any]:
    """Continue after a pause: the coordinator resumes only its own pause.
    After the operator's pause the time limit moves by the paused duration
    and a pending grace period restarts in full; after the coordinator's
    pause the deadline never moved."""
    c, actor = await mgr.actor(cid, token, origin, allow=frozenset({"coordinator", "operator"}))
    async with mgr.lock(cid):
        mgr.ensure_live(c)
        if c.paused_by is None:
            return await mgr.view(c, "operator")
        if actor.is_coordinator and c.paused_by != "coordinator":
            raise ToolError(ErrorCode.PERMISSION_DENIED,
                            "the operator paused this composition: only the operator resumes")
        _coordinator_budget(mgr, c, actor)
        now = mgr.clock_ms()
        paused_for = now - (c.paused_at_ms or now)
        frozen = c.paused_by == "operator"
        if frozen:
            c.paused_total_ms += paused_for
            if c.time_limit_at_ms is not None:
                c.time_limit_at_ms += paused_for
            if c.warned_at_ms is not None:
                c.warned_at_ms = now  # the grace period restarts in full
        targets = _pause_targets(mgr, c, c.paused_by)
        c.paused_by, c.paused_at_ms = None, None
        if frozen:
            mgr.arm(c)
        sess = _session(mgr, c)
        for pid in targets:
            await sess.post_order(new_note("continue", pid, "resumed"))
        await mgr.record(c, actor, "resume", {"paused_ms": paused_for})
        await mgr.save(c)
    await mgr.event(c, "composition.resumed", {
        "composition_id": cid, "session_id": c.session_id, "by": _who(actor)})
    return await mgr.view(c, "operator")
