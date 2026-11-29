"""An in-process broker core for CompositionManager tests: real ToolDeps,
session registry and persistence DB, fake launcher connections."""
from __future__ import annotations

import asyncio
import base64
import hashlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from sessionweave.account_events import Origin
from sessionweave.compositions import CompositionStore
from sessionweave.config import load_deployment_defaults
from sessionweave.connections import ConnectionManager
from sessionweave.launchers import parse_hello_v2
from sessionweave.persistence import PersistenceStore
from sessionweave.registry import SessionRegistry
from sessionweave.tools import ToolDeps, session_join
from tests.unit.fakes import FakeHandle

ORIGIN = Origin("127.0.0.1", None)


def key(n: int) -> str:
    return f"lk_{n:032x}"


def prof(pid: str, *, max_instances: int = 2, coordinator: bool = False) -> dict[str, Any]:
    return {"id": pid, "domain": "ops", "role": pid, "capabilities": [], "description": "",
            "runtime": "claude", "model": "", "access": {"preset": "reader"}, "limits": {},
            "max_instances": max_instances, "coordinator_capable": coordinator}


class FakeConn:
    """A launcher connection: records frames, answers report relays from
    ``reports`` (launch_id -> bytes) through the registry, or fails sends."""

    def __init__(self, deps: ToolDeps, *, broken: bool = False) -> None:
        self.deps = deps
        self.broken = broken
        self.launcher_id = ""
        self.sent: list[dict[str, Any]] = []
        self.reports: dict[str, bytes] = {}
        self.errors: dict[str, str] = {}

    async def send_json(self, data: Any) -> None:
        if self.broken:
            raise RuntimeError("socket closed")
        self.sent.append(data)
        kind = data.get("type")
        if kind in ("report_info", "report_read"):
            asyncio.get_running_loop().call_soon(self._answer, data)

    def _answer(self, msg: dict[str, Any]) -> None:
        lid = msg["launch_id"]
        body = self.reports.get(lid)
        out: dict[str, Any] = {"type": msg["type"] + "_result", "request_id": msg["request_id"]}
        if lid in self.errors or body is None:
            out.update(ok=False, error=self.errors.get(lid, "report_missing"))
        elif msg["type"] == "report_info":
            out.update(ok=True, size=len(body), sha256=hashlib.sha256(body).hexdigest())
        else:
            off, n = msg["offset"], msg["length"]
            out.update(ok=True, data_b64=base64.b64encode(body[off:off + n]).decode(),
                       eof=off + n >= len(body))
        self.deps.launchers.on_reply(self.launcher_id, out)

    def frames(self, kind: str) -> list[dict[str, Any]]:
        return [f for f in self.sent if f.get("type") == kind]


def register(deps: ToolDeps, n: int, *profiles: dict[str, Any], owner: str | None = None,
             features: tuple[str, ...] = ("composition",), broken: bool = False,
             machine: str = "box") -> FakeConn:
    conn = FakeConn(deps, broken=broken)
    hello = {"type": "hello", "machine": machine, "visibility": "personal",
             "allowed_accounts": [], "profiles": list(profiles) or [prof("coord", coordinator=True),
                                                                    prof("obs")],
             "protocol": 2, "launcher_key": key(n), "features": list(features)}
    conn.launcher_id, rejected = deps.launchers.register(
        conn, owner, hello, v2=parse_hello_v2(hello, deploy_allowed=True))
    assert rejected == []
    return conn


def definition(coord_key: str, team: list[tuple[str, str]] | None = None,
               **end: Any) -> dict[str, Any]:
    return {
        "title": "t", "coordinator": {"launcher_key": coord_key, "profile_id": "coord"},
        "team": [{"launcher_key": k, "profile_id": p} for p, k in (team or [])],
        "goal": "g", "expected": "e",
        "end": {"mode": "ends_by_itself", "time_limit_s": None, **end},
    }


@asynccontextmanager
async def core(tmp_path: Path) -> AsyncIterator[ToolDeps]:
    store = PersistenceStore(str(tmp_path / "core.db"))
    await store.init(pool_size=1)
    defaults = load_deployment_defaults({})
    registry = SessionRegistry(defaults=defaults, connections=ConnectionManager(), store=store)
    deps = ToolDeps(registry=registry, bounds=defaults.bounds)
    deps.compositions.store = CompositionStore(store)
    deps.compositions.min_time_limit_s = 1
    deps.compositions.min_grace_s = 1
    try:
        yield deps
    finally:
        for task in list(deps.compositions._tasks):
            task.cancel()
        deps.compositions.cancel_timers()
        await asyncio.sleep(0)
        await store.close()


async def start(deps: ToolDeps, d: dict[str, Any]) -> dict[str, Any]:
    return await deps.compositions.start({"definition": d}, bearer=None, origin=ORIGIN,
                                         public_base_url=None, broker_url=None)


async def join_order(deps: ToolDeps, order: dict[str, Any],
                     handle: FakeHandle | None = None) -> dict[str, Any]:
    return await session_join(deps, handle or FakeHandle(), {
        "session_id": order["session_id"], "join_token": order["join_credential"],
        "role": "x"})


async def settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0.01)
