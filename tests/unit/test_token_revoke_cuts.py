"""A revoke cuts what the whole tree opened, can be repeated, and is finished
even when a cut fails or the caller goes away."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from sessionweave import accounts_api
from sessionweave.account_events import EventLog, Origin
from sessionweave.accounts import AccountStore
from sessionweave.persistence import PersistenceStore


class _Cuts:
    """Stands for the firehose and the launcher registry: records the token ids."""

    def __init__(self) -> None:
        self.seen: list[str] = []
        self.fail: set[str] = set()
        self.gate = asyncio.Event()
        self.gate.set()

    async def close_for_account(
        self, account_id: str, token_id: str | None = None, **kw: Any
    ) -> int:
        await self.gate.wait()
        assert token_id is not None
        if token_id in self.fail:
            raise RuntimeError("cut failed")
        self.seen.append(token_id)
        return 0


@dataclass
class Env:
    accounts: AccountStore
    events: EventLog
    deps: Any
    firehose: _Cuts
    launchers: _Cuts
    aid: str
    ids: list[str]  # a, its child b, b's child c

    async def revoke(self) -> None:
        await accounts_api.revoke_token(
            self.deps, self.accounts, self.firehose, self.aid, self.ids[0],
            by="self", origin=Origin("127.0.0.1", None))

    async def revoked_events(self) -> list[str]:
        events, _, _ = await self.events.list_events(0, account_id=None, limit=100)
        return sorted(e["data"]["token"]["id"] for e in events if e["kind"] == "token.revoked")


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    store = PersistenceStore(str(tmp_path / "cuts.db"))
    await store.init(pool_size=2)
    events = EventLog(store)
    accounts = AccountStore(store, events=events)
    aid = (await accounts.create("Alice")).account_id
    ids: list[str] = []
    for label in "abc":
        parent = ids[-1] if ids else None
        _, meta = await accounts.create_token(aid, label, approved_by=parent, minted_by=parent)
        ids.append(meta.token_id)
    firehose, launchers = _Cuts(), _Cuts()
    deps = SimpleNamespace(events=events, launchers=launchers, remote_sessions=None)
    yield Env(accounts, events, deps, firehose, launchers, aid, ids)
    await store.close()


async def test_a_repeated_revoke_cuts_the_whole_tree_again(env: Env) -> None:
    # The rows are revoked, nothing was cut: as after an interrupted revoke.
    await env.accounts.revoke_token(env.aid, env.ids[0])
    await env.revoke()
    assert sorted(env.firehose.seen) == sorted(env.launchers.seen) == sorted(env.ids)
    assert await env.revoked_events() == []  # this call changed nothing


async def test_one_failing_cut_does_not_skip_the_others(env: Env) -> None:
    env.firehose.fail = {env.ids[0], env.ids[1]}
    await env.revoke()
    assert env.firehose.seen == [env.ids[2]]
    assert sorted(env.launchers.seen) == sorted(env.ids)
    assert await env.revoked_events() == sorted(env.ids)


async def test_a_caller_that_goes_away_does_not_stop_the_revoke(env: Env) -> None:
    env.firehose.gate.clear()
    caller = asyncio.create_task(env.revoke())
    for _ in range(200):
        if (await env.accounts.get_token(env.aid, env.ids[2])).revoked_at is not None:
            break
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    env.firehose.gate.set()
    for _ in range(200):
        if len(await env.revoked_events()) == 3:
            break
        await asyncio.sleep(0.01)
    assert sorted(env.launchers.seen) == sorted(env.ids)
    assert await env.revoked_events() == sorted(env.ids)
