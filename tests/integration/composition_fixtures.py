"""Shared helpers for the composition tests: a v2 launcher with the
``composition`` feature that answers ``report_info`` / ``report_read`` from an
in-memory ``reports`` dict, definitions and waits."""
from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
from collections.abc import AsyncIterator, Callable
from typing import Any
from urllib.parse import urlparse

import httpx
import websockets

from tests.integration.client import bearer


def prof(pid: str, *, max_instances: int = 2, coordinator: bool = False,
         domain: str = "ops", role: str | None = None, kind: str = "observer") -> dict[str, Any]:
    return {"id": pid, "domain": domain, "role": role or pid, "capabilities": [],
            "description": f"the {pid} agent", "runtime": "claude", "model": "",
            "access": {"preset": "reader"}, "limits": {}, "max_instances": max_instances,
            "kind": kind, "coordinator_capable": coordinator}


DEFAULT_PROFILES = [prof("coord", coordinator=True, kind="operator"), prof("obs"),
                    prof("obs2"), prof("busy", max_instances=1)]


class CompLauncher:
    """A v2 launcher client: records every non-ping frame and answers the
    report relays from ``reports`` (launch_id -> bytes)."""

    def __init__(self, ws: Any, welcome: dict[str, Any], key: str, machine: str) -> None:
        self.ws = ws
        self.welcome = welcome
        self.key = key
        self.machine = machine
        self.launcher_id: str = welcome["launcher_id"]
        self.reports: dict[str, bytes] = {}
        # launch_id -> the error report_info / report_read answer with
        self.report_errors: dict[str, str] = {}
        # Answer report_read with this many extra bytes (a misbehaving launcher).
        self.extra_bytes = 0
        self.close_on_launch = False
        # Like the Runner: confirm a stop with ``stopped`` (after this delay;
        # None: never), and optionally answer launch orders ``started``.
        self.stop_ack_delay: float | None = 0.0
        self.auto_start = False
        # Refuse launch orders of these profiles (launch_result failed no_free_slot).
        self.refuse: set[str] = set()
        self.frames: list[dict[str, Any]] = []
        self._acks: set[asyncio.Task[None]] = set()
        self.inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._reader = asyncio.create_task(self._read())

    async def _answer(self, msg: dict[str, Any]) -> None:
        lid, rid = msg.get("launch_id"), msg.get("request_id")
        data = self.reports.get(str(lid))
        err = self.report_errors.get(str(lid))
        kind = msg["type"] + "_result"
        if err is not None or data is None:
            out = {"type": kind, "request_id": rid, "ok": False,
                   "error": err or ("report_missing" if data is None else "")}
        elif msg["type"] == "report_info":
            out = {"type": kind, "request_id": rid, "ok": True, "size": len(data),
                   "sha256": hashlib.sha256(data).hexdigest()}
        else:
            offset, length = int(msg["offset"]), int(msg["length"])
            chunk = data[offset:offset + length] + b"x" * self.extra_bytes
            out = {"type": kind, "request_id": rid, "ok": True,
                   "data_b64": base64.b64encode(chunk).decode(),
                   "eof": offset + length >= len(data)}
        await self.ws.send(json.dumps(out))

    async def _read(self) -> None:
        with contextlib.suppress(Exception):
            async for raw in self.ws:
                msg = json.loads(raw)
                if msg.get("type") == "ping":
                    continue
                self.frames.append(msg)
                if msg.get("type") in ("report_info", "report_read"):
                    await self._answer(msg)
                if msg.get("type") == "launch" and self.close_on_launch:
                    await self.ws.close()
                if msg.get("type") == "launch" and msg.get("profile_id") in self.refuse:
                    await self.send({"type": "launch_result", "launch_id": msg["launch_id"],
                                     "status": "failed", "error": "no_free_slot"})
                elif msg.get("type") == "launch" and self.auto_start:
                    await self.send({"type": "launch_result", "launch_id": msg["launch_id"],
                                     "status": "started"})
                if msg.get("type") == "stop" and self.stop_ack_delay is not None:
                    self._acks.add(asyncio.create_task(self._ack_stop(msg, self.stop_ack_delay)))
                await self.inbox.put(msg)

    async def _ack_stop(self, msg: dict[str, Any], delay: float) -> None:
        await asyncio.sleep(delay)
        with contextlib.suppress(Exception):
            await self.send({"type": "stopped", "launch_id": msg["launch_id"],
                             "reason": msg.get("reason", "stopped")})

    async def expect(self, kind: str, timeout: float = 5.0) -> dict[str, Any]:
        while True:
            msg = await asyncio.wait_for(self.inbox.get(), timeout)
            if msg.get("type") == kind:
                return msg

    async def no_frame(self, kind: str, wait: float = 0.5) -> bool:
        """True when no ``kind`` frame arrives within ``wait`` seconds."""
        try:
            await self.expect(kind, timeout=wait)
        except TimeoutError:
            return True
        return False

    async def send(self, msg: dict[str, Any]) -> None:
        await self.ws.send(json.dumps(msg))

    async def join(self, c: httpx.AsyncClient, order: dict[str, Any]) -> dict[str, Any]:
        """Join the order's session with its launch credential (REST)."""
        await self.send({"type": "launch_result", "launch_id": order["launch_id"],
                         "status": "started"})
        r = await c.post(f"/v1/sessions/{order['session_id']}/participants",
                         headers=bearer(order["join_credential"]), json={"role": "x"})
        assert r.status_code == 201, r.text
        out: dict[str, Any] = r.json()
        return out

    async def close(self) -> None:
        for task in self._acks:
            task.cancel()
        with contextlib.suppress(Exception):
            await self.ws.close()
        self._reader.cancel()
        with contextlib.suppress(BaseException):
            await self._reader


@contextlib.asynccontextmanager
async def comp_launcher(
    base: str, key: str, *, token: str | None = None, machine: str = "node-a",
    profiles: list[dict[str, Any]] | None = None, features: list[str] | None = None,
    key_secret: str | None = None,
) -> AsyncIterator[CompLauncher]:
    url = f"ws://{urlparse(base).netloc}/v1/launchers/connect"
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = await websockets.connect(url, additional_headers=headers, max_size=None)
    hello: dict[str, Any] = {
        "type": "hello", "machine": machine, "visibility": "general", "allowed_accounts": [],
        "profiles": DEFAULT_PROFILES if profiles is None else profiles,
        "protocol": 2, "launcher_key": key,
        "features": ["composition"] if features is None else features,
    }
    if key_secret is not None:
        hello["key_secret"] = key_secret
    await ws.send(json.dumps(hello))
    welcome = json.loads(await ws.recv())
    assert welcome["type"] == "welcome", welcome
    fl = CompLauncher(ws, welcome, key, machine)
    try:
        yield fl
    finally:
        await fl.close()


def key(n: int) -> str:
    return f"lk_{n:032x}"


def comp_def(
    coordinator: tuple[str, Any], team: list[tuple[str, Any]] | None = None, **kw: Any,
) -> dict[str, Any]:
    """A definition; agents are ``(profile_id, launcher or launcher_key)``."""

    def ref(item: tuple[str, Any]) -> dict[str, str]:
        pid, lnc = item
        return {"launcher_key": lnc if isinstance(lnc, str) else lnc.key, "profile_id": pid}

    d: dict[str, Any] = {
        "title": "checkout", "coordinator": ref(coordinator),
        "team": [ref(t) for t in (team or [])],
        "goal": "drive 50 orders", "expected": "a report per component",
        "end": {"mode": "ends_by_itself", "time_limit_s": None},
    }
    d.update(kw)
    return d


async def get_comp(c: httpx.AsyncClient, cid: str, token: str | None) -> dict[str, Any]:
    r = await c.get(f"/v1/compositions/{cid}", headers=bearer(token) if token else {})
    assert r.status_code == 200, r.text
    out: dict[str, Any] = r.json()
    return out


async def wait_for(
    c: httpx.AsyncClient, cid: str, token: str | None,
    check: Callable[[dict[str, Any]], bool], timeout: float = 5.0,
) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        comp = await get_comp(c, cid, token)
        if check(comp):
            return comp
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"condition not met: {comp}")
        await asyncio.sleep(0.05)


async def wait_state(
    c: httpx.AsyncClient, cid: str, state: str, token: str | None, timeout: float = 5.0,
) -> dict[str, Any]:
    return await wait_for(c, cid, token, lambda x: x["state"] == state, timeout)


def code(r: httpx.Response) -> tuple[int, str]:
    body = r.json()
    err = body.get("error")
    return r.status_code, str(err.get("code") if isinstance(err, dict) else err)
