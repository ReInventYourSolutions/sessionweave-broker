"""LaunchManager in-process: selectors, coordinator launches, stop and observer hooks."""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from sessionweave.access import SessionAuth
from sessionweave.config import load_deployment_defaults
from sessionweave.connections import ConnectionManager
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.launchers import parse_hello_v2
from sessionweave.launches import Launch, _parse_body
from sessionweave.registry import SessionRegistry
from sessionweave.tools import ToolDeps, session_create, session_join
from tests.unit.fakes import FakeHandle

KEY = "lk_" + "ab" * 16
KEY2 = "lk_" + "cd" * 16
CID = "cmp_" + "0" * 16


@pytest.mark.parametrize("body, ok", [
    ({"task": "t", "launcher_key": KEY, "profile_id": "p"}, True),
    ({"task": "t", "launcher_id": "lnc_1", "profile_id": "p"}, True),
    ({"task": "t", "domain": "d", "role": "r"}, True),
    ({"task": "t", "launcher_key": KEY}, False),
    ({"task": "t", "launcher_key": KEY, "profile_id": "p", "domain": "d", "role": "r"}, False),
    ({"task": "t", "launcher_key": KEY, "launcher_id": "lnc_1", "profile_id": "p"}, False),
    ({"task": "t", "domain": "d", "role": "r", "profile_id": "p"}, False),
    ({"task": "t", "domain": "d"}, False),
    ({"task": "t", "profile_id": "p"}, False),
])
def test_parse_body_launcher_key(body: dict[str, Any], ok: bool) -> None:
    if ok:
        task, sel = _parse_body(body)
        assert task == "t" and set(sel) == set(body) - {"task"}
    else:
        with pytest.raises(ToolError) as e:
            _parse_body(body)
        assert e.value.code is ErrorCode.INVALID_REQUEST


class _Conn:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    def frames(self, kind: str) -> list[dict[str, Any]]:
        return [f for f in self.sent if f.get("type") == kind]


class _Observer:
    def __init__(self) -> None:
        self.joined: list[tuple[str, str]] = []
        self.final: list[tuple[str, str]] = []

    def on_launch_joined(self, lch: Launch, participant_id: str) -> None:
        self.joined.append((lch.launch_id, participant_id))

    def on_launch_final(self, lch: Launch) -> None:
        self.final.append((lch.launch_id, lch.status))


def _prof(pid: str, **kw: Any) -> dict[str, Any]:
    return {"id": pid, "domain": "ops", "role": pid, "capabilities": [], "description": "",
            "runtime": "claude", "model": "", "access": {"preset": "reader"}, "limits": {},
            "max_instances": 2, **kw}


def _deps() -> ToolDeps:
    defaults = load_deployment_defaults({})
    registry = SessionRegistry(defaults=defaults, connections=ConnectionManager())
    return ToolDeps(registry=registry, bounds=defaults.bounds)


def _register(deps: ToolDeps, owner: str | None, key: str, *profiles: str) -> tuple[str, _Conn]:
    conn = _Conn()
    hello = {"type": "hello", "machine": "box", "visibility": "general",
             "allowed_accounts": [], "profiles": [_prof(p) for p in profiles],
             "protocol": 2, "launcher_key": key, "features": ["composition"]}
    lid, rejected = deps.launchers.register(
        conn, owner, hello, v2=parse_hello_v2(hello, deploy_allowed=True))
    assert rejected == []
    return lid, conn


async def _session(deps: ToolDeps, purpose: dict[str, Any] | None = None) -> dict[str, Any]:
    return await session_create(deps, {"purpose": purpose} if purpose else {})


def _creator(deps: ToolDeps, made: dict[str, Any]) -> Any:
    from sessionweave.access import Principal

    del deps, made
    return Principal("creator", None)


async def _join(deps: ToolDeps, sid: str, credential: str) -> dict[str, Any]:
    return await session_join(deps, FakeHandle(), {
        "session_id": sid, "join_token": credential, "role": "x"})


async def test_coordinator_launch_order_and_join_makes_coordinator() -> None:
    deps = _deps()
    observer = _Observer()
    deps.launches.observer = observer
    _lid, conn = _register(deps, None, KEY, "coord")
    made = await _session(deps)
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    out = await deps.launches.launch(
        sess, _creator(deps, made), {"task": "brief", "launcher_key": KEY, "profile_id": "coord"},
        broker_url=None, owner_name=None, coordinator_of=CID)
    (order,) = conn.frames("launch")
    assert order["coordinator"] is True and order["composition_id"] == CID
    lch = deps.launches.get(out["launch_id"])
    assert lch is not None and lch.as_coordinator and lch.composition_id == CID
    assert lch.task == "brief" and lch.launcher_key == KEY
    joined = await _join(deps, made["session_id"], order["join_credential"])
    assert joined["coordinator_id"] == joined["participant_id"]
    assert observer.joined == [(out["launch_id"], joined["participant_id"])]
    assert [x.launch_id for x in deps.launches.launches_for(made["session_id"])] == [
        out["launch_id"]]
    assert deps.launches.launches_for("other") == []


async def test_coordinator_launch_never_replaces_existing_coordinator() -> None:
    deps = _deps()
    _lid, conn = _register(deps, None, KEY, "coord")
    made = await _session(deps)
    first = await _join(deps, made["session_id"], made["creator_token"])
    assert first["coordinator_id"] == first["participant_id"]
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    await deps.launches.launch(
        sess, _creator(deps, made), {"task": "b", "launcher_key": KEY, "profile_id": "coord"},
        broker_url=None, owner_name=None, coordinator_of=CID)
    (order,) = conn.frames("launch")
    joined = await _join(deps, made["session_id"], order["join_credential"])
    assert joined["coordinator_id"] == first["participant_id"]


async def test_plain_launch_order_has_no_coordinator_keys_nor_coordinator_join() -> None:
    deps = _deps()
    _lid, conn = _register(deps, None, KEY, "p1")
    made = await _session(deps)
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    await deps.launches.launch(
        sess, _creator(deps, made), {"task": "t", "launcher_key": KEY, "profile_id": "p1"},
        broker_url=None, owner_name=None)
    (order,) = conn.frames("launch")
    assert "coordinator" not in order and "composition_id" not in order
    joined = await _join(deps, made["session_id"], order["join_credential"])
    assert joined["coordinator_id"] is None


async def test_stop_pending_launch_fails_it_and_sends_stop() -> None:
    deps = _deps()
    observer = _Observer()
    deps.launches.observer = observer
    _lid, conn = _register(deps, None, KEY, "p1")
    made = await _session(deps)
    sid = made["session_id"]
    sess = deps.registry.get(sid)
    assert sess is not None
    out = await deps.launches.launch(
        sess, _creator(deps, made), {"task": "t", "launcher_key": KEY, "profile_id": "p1"},
        broker_url=None, owner_name=None)
    lid = out["launch_id"]
    with pytest.raises(ToolError) as e:
        deps.launches.stop("other-session", lid, "stopped_by_coordinator")
    assert e.value.code is ErrorCode.LAUNCH_NOT_FOUND
    lch = deps.launches.stop(sid, lid, "stopped_by_coordinator")
    assert lch.status == "failed" and lch.error == "stopped_by_coordinator"
    await asyncio.sleep(0.01)
    assert [f["launch_id"] for f in conn.frames("stop")] == [lid]
    assert observer.final == [(lid, "failed")]
    # a final launch is returned unchanged, nothing sent again
    assert deps.launches.stop(sid, lid, "x").error == "stopped_by_coordinator"
    await asyncio.sleep(0.01)
    assert len(conn.frames("stop")) == 1


async def test_observer_told_on_final_status_once() -> None:
    deps = _deps()
    observer = _Observer()
    deps.launches.observer = observer
    lnc_id, _conn = _register(deps, None, KEY, "p1")
    made = await _session(deps)
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    out = await deps.launches.launch(
        sess, _creator(deps, made), {"task": "t", "launcher_id": lnc_id, "profile_id": "p1"},
        broker_url=None, owner_name=None)
    deps.launches.on_result(lnc_id, {"launch_id": out["launch_id"], "status": "failed",
                                     "error": "runtime_unavailable"})
    deps.launches.on_result(lnc_id, {"launch_id": out["launch_id"], "status": "failed"})
    assert observer.final == [(out["launch_id"], "failed")]


async def test_observer_failure_is_logged_not_raised() -> None:
    deps = _deps()

    class _Boom:
        def on_launch_joined(self, lch: Launch, participant_id: str) -> None:
            raise RuntimeError("boom")

        def on_launch_final(self, lch: Launch) -> None:
            raise RuntimeError("boom")

    deps.launches.observer = _Boom()
    _lid, conn = _register(deps, None, KEY, "p1")
    made = await _session(deps)
    sess = deps.registry.get(made["session_id"])
    assert sess is not None
    await deps.launches.launch(
        sess, _creator(deps, made), {"task": "t", "launcher_key": KEY, "profile_id": "p1"},
        broker_url=None, owner_name=None)
    (order,) = conn.frames("launch")
    joined = await _join(deps, made["session_id"], order["join_credential"])
    assert joined["participant_id"]


async def test_composed_session_launches_only_on_owner_machines() -> None:
    deps = _deps()
    own_id, _own = _register(deps, "acc_alice", KEY, "p1")
    bob_id, _bob = _register(deps, "acc_bob", KEY2, "p1")
    plain = await _session(deps)
    composed = await _session(deps, {"kind": "composition", "composition_id": CID})
    for made in (plain, composed):
        sess = deps.registry.get(made["session_id"])
        assert sess is not None
        sess.auth = SessionAuth(None, "acc_alice")
    psess, csess = deps.registry.get(plain["session_id"]), deps.registry.get(
        composed["session_id"])
    assert psess is not None and csess is not None
    assert psess.composition_id is None and csess.composition_id == CID
    body = {"task": "t", "launcher_id": bob_id, "profile_id": "p1"}
    # a plain session may name another account's general launcher (today's rule)
    out = await deps.launches.launch(psess, _creator(deps, plain), body,
                                     broker_url=None, owner_name="alice")
    assert out["launcher_id"] == bob_id
    with pytest.raises(ToolError) as e:
        await deps.launches.launch(csess, _creator(deps, composed), body,
                                   broker_url=None, owner_name="alice")
    assert e.value.code is ErrorCode.PROFILE_NOT_FOUND and "owner" in e.value.message
    # launcher_key resolves among the owner's launchers only
    with pytest.raises(ToolError) as e:
        await deps.launches.launch(
            csess, _creator(deps, composed),
            {"task": "t", "launcher_key": KEY2, "profile_id": "p1"},
            broker_url=None, owner_name="alice")
    assert e.value.code is ErrorCode.PROFILE_NOT_FOUND
    out = await deps.launches.launch(
        csess, _creator(deps, composed), {"task": "t", "launcher_key": KEY, "profile_id": "p1"},
        broker_url=None, owner_name="alice")
    assert out["launcher_id"] == own_id
    # discovery: the composed session sees only the owner's machines
    agents = deps.launchers.profiles_for(csess, "ops", owner_name="alice", owner_only=True)
    assert {a["launcher_id"] for a in agents} == {own_id}
    assert agents[0]["launcher_key"] == KEY
    everyone = deps.launchers.profiles_for(psess, "ops", owner_name="alice")
    assert {a["launcher_id"] for a in everyone} == {own_id, bob_id}
    assert deps.launchers.domains_for(csess, owner_name="alice", owner_only=True) == ["ops"]


def test_composition_id_needs_composition_kind() -> None:
    from sessionweave.session import composition_id_of

    assert composition_id_of({"kind": "composition", "composition_id": CID}) == CID
    assert composition_id_of({"kind": "other", "composition_id": CID}) is None
    assert composition_id_of({"kind": "composition", "composition_id": "x"}) is None
    assert composition_id_of(None) is None
