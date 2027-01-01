"""Automatic activation in DeviceLoginManager: the name table, limits and doubts (fake clock)."""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from ipaddress import ip_network
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from sessionweave.account_events import EventLog
from sessionweave.accounts import Account, AccountStore
from sessionweave.config import DeviceLoginSettings
from sessionweave.device_logins import Approver, DeviceLoginManager
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.persistence import PersistenceStore
from sessionweave.tools import ToolDeps

ADMIN = Approver("admin", None)
NETWORKS = (ip_network("10.0.0.0/8"),)
LEVELS = ["new-names", "any-name"]


class Clock:
    def __init__(self) -> None:
        self.ms = 1_000_000_000

    def __call__(self) -> int:
        return self.ms


@dataclass
class Env:
    deps: Any
    accounts: AccountStore
    events: EventLog
    clock: Clock

    def manager(self, names: Any = "new-names", url: str | None = None) -> DeviceLoginManager:
        settings = DeviceLoginSettings(url, NETWORKS, names)
        return DeviceLoginManager(self.deps, settings, self.clock)

    async def approved_events(self) -> list[dict[str, Any]]:
        events, _, _ = await self.events.list_events(0, account_id=None, limit=100)
        return [e["data"] for e in events if e["kind"] == "device_login.approved"]


async def start(
    mgr: DeviceLoginManager, name: str | None, *, listed: bool = True, ip: str = "10.0.0.5"
) -> dict[str, Any]:
    body = {} if name is None else {"account_name": name}
    return await mgr.start(body, ip=ip, auto_allowed=listed)


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    store = PersistenceStore(str(tmp_path / "auto.db"))
    await store.init(pool_size=2)
    events = EventLog(store)
    accounts = AccountStore(store, events=events)
    deps = SimpleNamespace(
        accounts=accounts, events=events, account_max_tokens=20, broker_id="brk_0123456789abcdef")
    yield Env(cast(ToolDeps, deps), accounts, events, Clock())
    await store.close()


def assert_approved(out: dict[str, Any]) -> None:
    assert out["status"] == "approved", out
    assert out["user_code"] is None and out["verification_url"] is None
    assert out["expires_in"] == 600 and out["interval"] == 5


def assert_pending(out: dict[str, Any]) -> None:
    assert out["status"] == "pending" and out["user_code"], out


async def existing(env: Env, status: str) -> Account:
    return await env.accounts.create("alice", status=status)


@pytest.mark.parametrize("level", LEVELS)
async def test_a_new_name_gets_an_account(env: Env, level: str) -> None:
    mgr = env.manager(level)
    out = await start(mgr, "alice")
    assert_approved(out)
    [account] = await env.accounts.list_accounts()
    assert (account.name, account.status, account.created_by) == ("alice", "active", "auto")
    got = await mgr.collect(out["device_code"], ip="10.0.0.5")
    assert (got["status"], got["account_id"]) == ("approved", account.account_id)
    meta = await env.accounts.get_token(account.account_id, got["token_id"])
    assert meta.remote_owner is False
    assert await env.approved_events() == [{
        "label": "agent", "hostname": "", "ip": "10.0.0.5", "by": f"auto:{level}",
        "approver_ip": None}]


@pytest.mark.parametrize(
    "level,status,approved",
    [
        ("new-names", "active", False), ("new-names", "pending", False),
        ("new-names", "disabled", False), ("any-name", "active", True),
        ("any-name", "pending", False), ("any-name", "disabled", False),
    ],
)
async def test_an_existing_name(env: Env, level: str, status: str, approved: bool) -> None:
    account = await existing(env, status)
    mgr = env.manager(level)
    out = await start(mgr, "Alice")  # names compare without case
    (assert_approved if approved else assert_pending)(out)
    assert await env.accounts.list_accounts() == [account]  # none made, none changed
    if approved:
        got = await mgr.collect(out["device_code"], ip="10.0.0.5")
        assert got["account_id"] == account.account_id
    else:
        assert [r["account_name"] for r in mgr.list_pending()] == ["Alice"]


@pytest.mark.parametrize("level", LEVELS)
@pytest.mark.parametrize("status", [None, "active", "pending", "disabled"])
async def test_from_elsewhere_everything_waits(
    env: Env, level: str, status: str | None
) -> None:
    accounts = [await existing(env, status)] if status else []
    mgr = env.manager(level)
    assert_pending(await start(mgr, "alice", listed=False))
    assert await env.accounts.list_accounts() == accounts


@pytest.mark.parametrize("level", LEVELS)
async def test_without_a_name_the_request_is_ordinary(env: Env, level: str) -> None:
    assert_pending(await start(env.manager(level), None))
    assert await env.accounts.list_accounts() == []


@pytest.mark.parametrize("level", LEVELS)
async def test_with_a_login_url_the_name_is_ignored(env: Env, level: str) -> None:
    mgr = env.manager(level, url="https://cockpit.example.com/connect")
    for name in ("alice", "!not a name!"):
        out = await start(mgr, name)
        assert_pending(out)
        assert out["verification_url"]
    assert await env.accounts.list_accounts() == []
    assert [r["account_name"] for r in mgr.list_pending()] == [None, None]


async def test_attempts_are_limited_per_address(env: Env) -> None:
    await env.accounts.create("taken")
    mgr = env.manager()
    for i in range(10):  # approved or not, each counts
        out = await start(mgr, "taken" if i % 2 else f"new{i}")
        if not i % 2:
            await mgr.collect(out["device_code"], ip="10.0.0.5")
        env.clock.ms += 30_000
    with pytest.raises(ToolError) as e:
        await start(mgr, "one-more")
    assert e.value.code is ErrorCode.RATE_LIMITED
    assert "one-more" not in [a.name for a in await env.accounts.list_accounts()]
    assert len(mgr.list_pending()) == 5  # the refused one left nothing
    assert_pending(await start(mgr, None))  # not an attempt
    assert_approved(await start(mgr, "other", ip="10.0.0.6"))
    env.clock.ms += 300_001  # the first is over 10 minutes old
    assert_approved(await start(mgr, "one-more"))


async def test_an_account_at_its_token_limit_waits(env: Env) -> None:
    account = await existing(env, "active")
    env.deps.account_max_tokens = 2
    await env.accounts.create_token(account.account_id, "a")
    mgr = env.manager("any-name")
    assert_approved(await start(mgr, "alice"))  # the approved one takes the last place
    assert_pending(await start(mgr, "alice"))


async def test_an_eleventh_uncollected_machine_waits(env: Env) -> None:
    await existing(env, "active")
    env.deps.account_max_tokens = 100
    mgr = env.manager("any-name")
    for i in range(10):
        assert_approved(await start(mgr, "alice", ip=f"10.0.1.{i}"))
    assert_pending(await start(mgr, "alice", ip="10.0.1.99"))


@pytest.mark.parametrize("level", LEVELS)
async def test_two_machines_asking_for_one_new_name(env: Env, level: str) -> None:
    mgr = env.manager(level)
    got = await asyncio.gather(start(mgr, "bob"), start(mgr, "BOB", ip="10.0.0.6"))
    assert len(await env.accounts.list_accounts()) == 1
    statuses = sorted(o["status"] for o in got)
    assert statuses == (["approved", "approved"] if level == "any-name"
                        else ["approved", "pending"])


@pytest.mark.parametrize("level,approved", [("new-names", False), ("any-name", True)])
async def test_a_name_taken_while_creating_it_is_an_existing_one(
    env: Env, monkeypatch: pytest.MonkeyPatch, level: str, approved: bool
) -> None:
    real = env.accounts.look_alikes

    async def not_yet(name: str) -> list[Account]:
        monkeypatch.setattr(env.accounts, "look_alikes", real)
        await env.accounts.create("bob")  # someone else, just now
        return []

    monkeypatch.setattr(env.accounts, "look_alikes", not_yet)
    out = await start(env.manager(level), "bob")
    (assert_approved if approved else assert_pending)(out)
    assert [a.created_by for a in await env.accounts.list_accounts()] == ["admin"]


@pytest.mark.parametrize("method", ["look_alikes", "create", "list_tokens"])
async def test_a_failure_leaves_the_request_to_a_person(
    env: Env, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    async def boom(*a: Any, **k: Any) -> Any:
        raise RuntimeError("database is gone")

    mgr = env.manager()
    monkeypatch.setattr(env.accounts, method, boom)
    out = await start(mgr, "alice")
    assert_pending(out)
    assert [r["user_code"] for r in mgr.list_pending()] == [out["user_code"]]


async def test_a_person_who_decided_first_wins(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    await existing(env, "active")
    mgr = env.manager("any-name")
    real = env.accounts.find_by_name

    async def denied_meanwhile(name: str) -> Account | None:
        mgr.deny(mgr.list_pending()[0]["user_code"], ADMIN)
        return await real(name)

    monkeypatch.setattr(env.accounts, "find_by_name", denied_meanwhile)
    out = await start(mgr, "alice")
    assert_pending(out)
    assert await mgr.collect(out["device_code"], ip="10.0.0.5") == {"status": "denied"}
    assert await env.approved_events() == []


async def test_find_by_name(env: Env) -> None:
    account = await env.accounts.create("Alice")
    assert await env.accounts.find_by_name("aLICE") == account
    assert await env.accounts.find_by_name("alic") is None
    assert await env.accounts.find_by_name("Alic_") is None  # not a pattern


async def test_an_automatic_approval_is_collected_within_ten_minutes(env: Env) -> None:
    mgr = env.manager()
    in_time, late = await start(mgr, "alice"), await start(mgr, "bob")
    env.clock.ms += 599_999
    assert (await mgr.collect(in_time["device_code"], ip="10.0.0.5"))["status"] == "approved"
    env.clock.ms += 1
    assert await mgr.collect(late["device_code"], ip="10.0.0.5") == {"status": "expired"}


async def test_spaces_in_a_requested_name_count_as_one(env: Env) -> None:
    assert_approved(await start(env.manager(), "  Bob \t  Smith "))
    assert [a.name for a in await env.accounts.list_accounts()] == ["Bob Smith"]
    assert_pending(await start(env.manager(), "bob    smith"))
    assert_approved(await start(env.manager("any-name"), "bob    smith"))
    assert len(await env.accounts.list_accounts()) == 1


@pytest.mark.parametrize("level", LEVELS)
@pytest.mark.parametrize(
    "stored,asked",
    [
        ("Bob  Smith", "Bob Smith"), ("Bob\u00a0Smith", "bob smith"),
        ("\uff22\uff4f\uff42", "Bob"), ("Bo\u200bb", "Bob"), ("Stra\u00dfe", "strasse"),
    ],
)
async def test_a_look_alike_of_an_account_waits(
    env: Env, level: str, stored: str, asked: str
) -> None:
    account = await env.accounts.create(stored)
    assert_pending(await start(env.manager(level), asked))
    assert await env.accounts.list_accounts() == [account]


@pytest.mark.parametrize("level", LEVELS)
async def test_a_name_two_accounts_look_like_waits(env: Env, level: str) -> None:
    await env.accounts.create("Bob")
    await env.accounts.create("Bo\u200bb")
    assert_pending(await start(env.manager(level), "bob"))  # though one is equal
    assert len(await env.accounts.list_accounts()) == 2


async def test_two_look_alikes_created_together(env: Env) -> None:
    got = await asyncio.gather(
        env.accounts.create("bob", distinct=True),
        env.accounts.create("\uff42\uff4f\uff42", distinct=True),
        return_exceptions=True)
    assert [g.code for g in got if isinstance(g, ToolError)] == [ErrorCode.ACCOUNT_NAME_TAKEN]
    assert len(await env.accounts.list_accounts()) == 1


@contextlib.asynccontextmanager
async def busy_reader(env: Env) -> AsyncIterator[None]:
    """A read left half done: its connection keeps seeing the database as it was."""
    for name in ("one", "two"):
        await env.accounts.create(name)
    async with env.accounts._read().execute("SELECT name FROM accounts") as cur:
        await cur.fetchone()
        yield


async def test_a_look_alike_committed_a_moment_ago_is_seen(env: Env) -> None:
    async with busy_reader(env):
        await env.accounts.create("bob")
        with pytest.raises(ToolError) as e:
            await env.accounts.create("\uff42\uff4f\uff42", distinct=True)
    assert e.value.code is ErrorCode.ACCOUNT_NAME_TAKEN


async def test_a_second_look_alike_just_committed_keeps_the_request_waiting(env: Env) -> None:
    await env.accounts.create("bob")
    async with busy_reader(env):
        await env.accounts.create("bo\u200bb")
        assert_pending(await start(env.manager("any-name"), "bob"))


async def test_invisible_characters_do_not_hide_a_composed_letter(env: Env) -> None:
    account = await env.accounts.create("Jose\u200b\u0301")
    assert await env.accounts.look_alikes("jos\u00e9") == [account]


@pytest.mark.parametrize("level", LEVELS)
async def test_the_log_says_that_a_similar_name_exists(
    env: Env, level: str, caplog: pytest.LogCaptureFixture
) -> None:
    await env.accounts.create("Bo\u200bb")
    with caplog.at_level(logging.INFO, logger="sessionweave.device_logins"):
        out = await start(env.manager(level), "bob")
    assert_pending(out)
    lines = [r for r in caplog.records if "similar" in r.getMessage()]
    assert [(r.levelno, r.getMessage()) for r in lines] == [(
        logging.INFO,
        "device login not approved automatically: address=10.0.0.5 reason=a similar "
        "account name exists")]
    for secret in ("bob", out["user_code"], out["device_code"]):
        assert secret not in caplog.text.lower() and secret not in caplog.text
