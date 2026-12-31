"""DeviceLoginManager: request, look up, approve, deny, collect (fake clock)."""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from sessionweave.account_events import EventLog
from sessionweave.accounts import Account, AccountStore
from sessionweave.config import DeviceLoginSettings
from sessionweave.device_logins import Approver, DeviceLoginManager, clean_text
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.persistence import PersistenceStore
from sessionweave.tools import ToolDeps

ADMIN = Approver("admin", None)
URL = "https://cockpit.example.com/connect"
BROKER_ID = "brk_0123456789abcdef"
ALPHABET = "BCDFGHJKLMNPQRSTVWXZ"


class Clock:
    def __init__(self) -> None:
        self.ms = 1_000_000_000

    def __call__(self) -> int:
        return self.ms

    def advance(self, seconds: float) -> None:
        self.ms += int(seconds * 1000)


@dataclass
class Env:
    deps: Any
    accounts: AccountStore
    events: EventLog
    clock: Clock
    mgr: DeviceLoginManager
    acc: Account
    owner: Approver

    def manager(self, **settings: Any) -> DeviceLoginManager:
        return DeviceLoginManager(self.deps, DeviceLoginSettings(**settings), self.clock)

    async def start(self, ip: str = "203.0.113.7", **body: Any) -> dict[str, Any]:
        return await self.mgr.start(body, ip=ip, auto_allowed=False)

    async def approve(
        self, user_code: str, approver: Approver | None = None, **kw: Any
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"account_id": None, "label": None, "ip": "198.51.100.1", **kw}
        return await self.mgr.approve(user_code, approver or self.owner, **args)

    async def collect(self, device_code: str, ip: str = "203.0.113.7") -> dict[str, Any]:
        return await self.mgr.collect(device_code, ip=ip)

    async def minted(self) -> list[str]:
        """Token ids of the account, without the Cockpit's."""
        tokens = await self.accounts.list_tokens(self.acc.account_id)
        return [t.token_id for t in tokens if not t.remote_owner]

    async def kinds(self) -> list[str]:
        events, _, _ = await self.events.list_events(0, account_id=None, limit=100)
        return [e["kind"] for e in events]


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    store = PersistenceStore(str(tmp_path / "dl.db"))
    await store.init(pool_size=2)
    events = EventLog(store)
    accounts = AccountStore(store, events=events)
    deps = SimpleNamespace(
        accounts=accounts, events=events, account_max_tokens=4, broker_id=BROKER_ID)
    clock = Clock()
    acc = await accounts.create("Alice")
    mgr = DeviceLoginManager(cast(ToolDeps, deps), DeviceLoginSettings(login_url=URL), clock)
    # The Cockpit's token: one of the four the account may hold.
    _, cockpit = await accounts.create_token(acc.account_id, "cockpit", remote_owner=True)
    owner = Approver("owner", acc.account_id, cockpit.token_id)
    yield Env(deps, accounts, events, clock, mgr, acc, owner)
    await store.close()


def fails(code: ErrorCode) -> Any:
    class _Check:
        def __enter__(self) -> None:
            self.ctx = pytest.raises(ToolError)
            self.info = self.ctx.__enter__()

        def __exit__(self, *exc: Any) -> bool:
            handled = bool(self.ctx.__exit__(*exc))
            assert self.info.value.code is code, self.info.value
            return handled

    return _Check()


async def test_full_path(env: Env) -> None:
    out = await env.start(label="box", hostname="h1", os="linux", runtime="claude")
    assert out["device_code"].startswith("swd_") and len(out["device_code"]) > 40
    code = out["user_code"]
    assert len(code) == 9 and code[4] == "-" and set(code.replace("-", "")) <= set(ALPHABET)
    assert out["verification_url"] == f"{URL}#code={code}&broker={BROKER_ID}"
    assert (out["expires_in"], out["interval"], out["status"]) == (900, 5, "pending")
    assert await env.collect(out["device_code"]) == {"status": "pending", "interval": 5}

    seen = env.mgr.lookup(code, env.owner)
    assert seen == {
        "label": "box", "hostname": "h1", "os": "linux", "runtime": "claude",
        "ip": "203.0.113.7", "account_name": None,
        "created_at": env.clock.ms, "expires_at": env.clock.ms + 900_000,
    }
    assert env.mgr.list_pending() == [{"user_code": code, **seen}]

    assert await env.approve(code) == {
        "status": "approved", "account_id": env.acc.account_id,
        "account_name": "Alice", "label": "box",
    }
    assert env.mgr.list_pending() == []
    got = await env.collect(out["device_code"])
    token = got["token"]
    assert got == {
        "status": "approved", "token": token, "token_id": got["token_id"],
        "account_id": env.acc.account_id, "account_name": "Alice", "label": "box",
    }
    auth = await env.accounts.authenticate(token, int(time.time() * 1000), None)
    assert auth.account is not None and auth.account.account_id == env.acc.account_id
    assert auth.remote_owner is False and auth.token_label == "box"
    stored = await env.accounts.get_token(env.acc.account_id, got["token_id"])
    assert stored.network_policy == "any" and stored.expires_at is None
    assert await env.collect(out["device_code"]) == {"status": "expired"}

    events, _, _ = await env.events.list_events(0, account_id=None, limit=10)
    assert [(e["kind"], e["data"]) for e in events] == [
        ("device_login.approved", {
            "label": "box", "hostname": "h1", "ip": "203.0.113.7", "by": "self",
            "approver_ip": "198.51.100.1"}),
        ("token.created", {
            "token": {"id": got["token_id"], "label": "box"}, "by": "device_login",
            "ip": "203.0.113.7", "hostname": "h1"}),
    ]


async def test_code_is_normalised(env: Env) -> None:
    out = await env.start()
    typed = out["user_code"].lower().replace("-", " ")
    assert (await env.approve(typed))["status"] == "approved"


@pytest.mark.parametrize("typed", ["", "BCDF-GHJ", "BCDF-GHJKL", "ABCD-GHJK", "BCDF\tGHJK"])
async def test_not_a_code(env: Env, typed: str) -> None:
    await env.start()
    with fails(ErrorCode.DEVICE_LOGIN_NOT_FOUND):
        env.mgr.lookup(typed, env.owner)


async def test_labels(env: Env) -> None:
    first = await env.start(hostname="h1")
    assert env.mgr.lookup(first["user_code"], env.owner)["label"] == "h1"
    second = await env.start()
    assert env.mgr.lookup(second["user_code"], env.owner)["label"] == "agent"
    with fails(ErrorCode.INVALID_REQUEST):
        await env.approve(first["user_code"], label="x" * 65)
    assert (await env.approve(first["user_code"], label="mine"))["label"] == "mine"
    assert (await env.collect(first["device_code"]))["label"] == "mine"
    # an empty replacement keeps the requested one
    assert (await env.approve(second["user_code"], label="  "))["label"] == "agent"


def test_clean_text() -> None:
    assert clean_text("\x1b[31mevil\u202e\n", 64, "hostname") == "[31mevil"
    assert clean_text("  a   b\ud800 ", 64, "x") == "a b"
    assert clean_text("abc def", 4, "x") == "abc"
    assert clean_text(None, 4, "x") == ""
    with fails(ErrorCode.INVALID_REQUEST):
        clean_text(1, 4, "x")


async def test_requester_text(env: Env) -> None:
    out = await env.start(
        label="l" * 70, hostname="\x1b[31mevil\u202e\n", os="o" * 40, runtime="r" * 40,
        unknown="ignored")
    seen = env.mgr.lookup(out["user_code"], env.owner)
    assert seen["hostname"] == "[31mevil"
    assert (len(seen["label"]), len(seen["os"]), len(seen["runtime"])) == (64, 32, 32)
    for field in ("label", "hostname", "os", "runtime"):
        with fails(ErrorCode.INVALID_REQUEST):
            await env.mgr.start({field: 5}, ip="203.0.113.7", auto_allowed=False)


async def test_account_name(env: Env) -> None:
    # with a login_url it is ignored, whatever it is
    out = await env.start(account_name="@@ no")
    assert env.mgr.lookup(out["user_code"], env.owner)["account_name"] is None
    env.mgr = env.manager()
    out = await env.start(account_name="  Bob.b_1@x-y  ")
    assert out["verification_url"] is None and out["expires_in"] == 86_400
    assert env.mgr.lookup(out["user_code"], env.owner)["account_name"] == "Bob.b_1@x-y"
    for bad in ("", "   ", "-a", "a/b", "a" * 65, "é", 7):
        with fails(ErrorCode.INVALID_REQUEST):
            await env.start(account_name=bad)


async def test_who_approves(env: Env) -> None:
    other = await env.accounts.create("Bob")
    out = await env.start()
    with fails(ErrorCode.PERMISSION_FORBIDDEN):
        await env.approve(out["user_code"], account_id=other.account_id)
    with fails(ErrorCode.INVALID_REQUEST):
        await env.approve(out["user_code"], ADMIN)
    with fails(ErrorCode.ACCOUNT_NOT_FOUND):
        await env.approve(out["user_code"], ADMIN, account_id="acc_nope")
    got = await env.approve(out["user_code"], ADMIN, account_id=other.account_id)
    assert got["account_id"] == other.account_id
    events, _, _ = await env.events.list_events(0, account_id=other.account_id, limit=10)
    assert events[0]["data"]["by"] == "admin"
    own = await env.start()
    assert (await env.approve(own["user_code"], account_id=env.acc.account_id))["account_name"] \
        == "Alice"


async def test_unknown_decided_denied(env: Env) -> None:
    out = await env.start()
    assert env.mgr.deny(out["user_code"], env.owner) == {"status": "denied"}
    for _ in range(2):
        with fails(ErrorCode.DEVICE_LOGIN_DECIDED):
            env.mgr.deny(out["user_code"], env.owner)
    with fails(ErrorCode.DEVICE_LOGIN_DECIDED):
        env.mgr.lookup(out["user_code"], env.owner)
    with fails(ErrorCode.DEVICE_LOGIN_DECIDED):
        await env.approve(out["user_code"])
    assert await env.collect(out["device_code"]) == {"status": "denied"}
    assert await env.collect(out["device_code"]) == {"status": "expired"}
    with pytest.raises(ToolError) as gone:
        env.mgr.lookup(out["user_code"], env.owner)
    with pytest.raises(ToolError) as unknown:
        env.mgr.lookup("BBBB-BBBB", env.owner)
    assert gone.value.to_dict() == unknown.value.to_dict() == {
        "code": "device_login_not_found",
        "message": "no such code: it is wrong, expired or already used"}


async def test_two_approvers_at_once(env: Env) -> None:
    out = await env.start()
    got = await asyncio.gather(
        env.approve(out["user_code"]), env.approve(out["user_code"]), return_exceptions=True)
    errors = [g for g in got if isinstance(g, ToolError)]
    assert [e.code for e in errors] == [ErrorCode.DEVICE_LOGIN_DECIDED]
    assert await env.kinds() == ["device_login.approved"]


async def test_denied_while_being_approved(env: Env) -> None:
    out = await env.start()
    task = asyncio.create_task(env.approve(out["user_code"]))
    await asyncio.sleep(0)  # inside its first await
    env.mgr.deny(out["user_code"], env.owner)
    with fails(ErrorCode.DEVICE_LOGIN_DECIDED):
        await task
    assert await env.collect(out["device_code"]) == {"status": "denied"}


@pytest.mark.parametrize(("url", "life"), [(URL, 900), (None, 86_400)])
async def test_lifetime(env: Env, url: str | None, life: int) -> None:
    env.mgr = env.manager(login_url=url)
    out = await env.start()
    assert out["expires_in"] == life
    env.clock.advance(life - 1)
    assert (await env.collect(out["device_code"]))["status"] == "pending"
    env.clock.advance(1)
    assert await env.collect(out["device_code"]) == {"status": "expired"}
    with fails(ErrorCode.DEVICE_LOGIN_NOT_FOUND):
        env.mgr.lookup(out["user_code"], env.owner)
    assert env.mgr.list_pending() == []


@pytest.mark.parametrize(("wait", "status"), [(599, "approved"), (600, "expired")])
async def test_approval_extends_the_end(env: Env, wait: int, status: str) -> None:
    out = await env.start()
    env.clock.advance(899)
    await env.approve(out["user_code"])
    env.clock.advance(wait)
    assert (await env.collect(out["device_code"]))["status"] == status


@pytest.mark.parametrize("status", ["pending", "disabled"])
async def test_account_not_active_at_approval(env: Env, status: str) -> None:
    await env.accounts.update(env.acc.account_id, status=status)
    out = await env.start()
    with fails(ErrorCode.ACCOUNT_NOT_ACTIVE):
        await env.approve(out["user_code"], ADMIN, account_id=env.acc.account_id)
    assert (await env.collect(out["device_code"]))["status"] == "pending"


async def test_disabled_between_approval_and_collection(env: Env) -> None:
    out = await env.start()
    await env.approve(out["user_code"])
    await env.accounts.update(env.acc.account_id, status="disabled")
    with fails(ErrorCode.ACCOUNT_NOT_ACTIVE):
        await env.collect(out["device_code"])
    assert await env.collect(out["device_code"]) == {"status": "expired"}
    assert await env.minted() == []


async def test_token_limit_at_approval(env: Env) -> None:
    for i in range(3):
        await env.accounts.create_token(env.acc.account_id, f"t{i}")
    out = await env.start()
    with fails(ErrorCode.ACCOUNT_TOKEN_LIMIT):
        await env.approve(out["user_code"])
    # revoked and expired ones do not count
    tokens = await env.accounts.list_tokens(env.acc.account_id)
    await env.accounts.revoke_token(env.acc.account_id, tokens[-1].token_id)
    assert (await env.approve(out["user_code"]))["status"] == "approved"


async def test_token_limit_at_collection(env: Env) -> None:
    out = await env.start()
    await env.approve(out["user_code"])
    for i in range(3):
        await env.accounts.create_token(env.acc.account_id, f"t{i}")
    with fails(ErrorCode.ACCOUNT_TOKEN_LIMIT):
        await env.collect(out["device_code"])
    assert await env.collect(out["device_code"]) == {"status": "expired"}


async def test_minting_fails(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def boom(*a: Any, **k: Any) -> Any:
        raise RuntimeError("disk")

    out = await env.start()
    await env.approve(out["user_code"])
    monkeypatch.setattr(env.accounts, "create_token", boom)
    with caplog.at_level(logging.DEBUG, logger="sessionweave"), \
            fails(ErrorCode.DEVICE_LOGIN_FAILED):
        await env.collect(out["device_code"])
    assert "disk" in caplog.text
    assert out["device_code"] not in caplog.text and out["user_code"] not in caplog.text
    assert await env.collect(out["device_code"]) == {"status": "expired"}


async def test_concurrent_collects_mint_one_token(env: Env) -> None:
    out = await env.start()
    await env.approve(out["user_code"])
    got = await asyncio.gather(*(env.collect(out["device_code"]) for _ in range(50)))
    assert [g["status"] for g in got].count("approved") == 1
    assert [g["status"] for g in got].count("pending") == 49
    assert len(await env.minted()) == 1


async def test_collecting_is_never_purged_or_evicted(env: Env) -> None:
    out = await env.start()
    await env.approve(out["user_code"])
    release = asyncio.Event()
    real = env.accounts.create_token

    async def slow(*a: Any, **k: Any) -> Any:
        await release.wait()
        return await real(*a, **k)

    env.accounts.create_token = slow  # type: ignore[method-assign]
    task = asyncio.create_task(env.collect(out["device_code"]))
    await asyncio.sleep(0.05)
    env.clock.advance(10_000)
    assert env.mgr.list_pending() == []  # purges
    assert (await env.collect(out["device_code"]))["status"] == "pending"
    with fails(ErrorCode.DEVICE_LOGIN_DECIDED):
        env.mgr.lookup(out["user_code"], env.owner)
    release.set()
    assert (await task)["status"] == "approved"


@pytest.mark.parametrize(("first", "second"), [
    ("203.0.113.7", "203.0.113.7"),
    ("2001:db8:1:2::1", "2001:db8:1:2:ffff::9"),
    ("203.0.113.7", "::ffff:203.0.113.7"),
])
async def test_open_requests_per_address(env: Env, first: str, second: str) -> None:
    for i in range(10):
        await env.start(ip=first if i % 2 else second)
    with fails(ErrorCode.DEVICE_LOGIN_LIMIT):
        await env.start(ip=second)
    await env.start(ip="198.51.100.77")
    env.clock.advance(900)
    await env.start(ip=first)


async def test_creations_per_minute(env: Env) -> None:
    for _ in range(10):
        out = await env.start()
        env.mgr.deny(out["user_code"], ADMIN)
        assert (await env.collect(out["device_code"]))["status"] == "denied"
    with fails(ErrorCode.RATE_LIMITED):
        await env.start()
    await env.start(ip="198.51.100.77")
    env.clock.advance(61)
    await env.start()


async def test_polls_per_minute(env: Env) -> None:
    for _ in range(120):
        await env.collect("swd_nope")
    with fails(ErrorCode.RATE_LIMITED):
        await env.collect("swd_nope")
    await env.collect("swd_nope", ip="198.51.100.77")
    env.clock.advance(61)
    await env.collect("swd_nope")


def _ip(i: int) -> str:
    return f"10.{i // 250}.{i % 250}.1"


async def test_total_limit_evicts_from_the_fullest_address(env: Env) -> None:
    lone = await env.start(ip="192.0.2.1")
    made: list[list[dict[str, Any]]] = []
    for a in range(99):
        env.clock.advance(1)
        made.append([await env.start(ip=_ip(a)) for _ in range(10)])
    made.append([await env.start(ip=_ip(99)) for _ in range(9)])
    assert len(env.mgr.list_pending()) == 1000
    newcomer = await env.start(ip="192.0.2.2")
    assert len(env.mgr.list_pending()) == 1000
    # the oldest pending one of the full address whose oldest request is oldest
    assert await env.collect(made[0][0]["device_code"]) == {"status": "expired"}
    for kept in (lone, newcomer, made[0][1], made[1][0]):
        assert (await env.collect(kept["device_code"]))["status"] == "pending"


async def test_total_limit_with_nothing_to_evict(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sessionweave.device_logins.MAX_OPEN", 2)
    for i in range(2):
        out = await env.start(ip=_ip(i))
        await env.approve(out["user_code"], ADMIN, account_id=env.acc.account_id)
    with fails(ErrorCode.DEVICE_LOGIN_LIMIT):
        await env.start(ip=_ip(5))


async def test_wrong_codes_per_account(env: Env) -> None:
    out = await env.start()
    for _ in range(10):
        with fails(ErrorCode.DEVICE_LOGIN_NOT_FOUND):
            env.mgr.lookup("BBBB-BBBB", env.owner)
        with fails(ErrorCode.DEVICE_LOGIN_NOT_FOUND):
            await env.approve("BBBB-BBBB")
        with fails(ErrorCode.DEVICE_LOGIN_NOT_FOUND):
            env.mgr.deny("not a code", env.owner)
    with fails(ErrorCode.RATE_LIMITED):
        env.mgr.lookup("BBBB-BBBB", env.owner)
    # the right code is refused too: the limit would not stop a guesser
    with fails(ErrorCode.RATE_LIMITED):
        await env.approve(out["user_code"])
    with fails(ErrorCode.RATE_LIMITED):
        env.mgr.deny(out["user_code"], env.owner)
    for _ in range(40):  # the admin is exempt
        with fails(ErrorCode.DEVICE_LOGIN_NOT_FOUND):
            env.mgr.lookup("BBBB-BBBB", ADMIN)
    assert env.mgr.lookup(out["user_code"], Approver("owner", "acc_other"))
    env.clock.advance(601)
    out = await env.start()
    assert env.mgr.lookup(out["user_code"], env.owner)


async def test_log_lines(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="sessionweave.device_logins")
    denied = await env.start(ip="192.0.2.10", hostname="SECRETHOST")
    env.mgr.deny(denied["user_code"], env.owner)
    await env.start(ip="192.0.2.11", hostname="SECRETHOST")
    env.clock.advance(901)
    env.mgr.list_pending()
    lines = [r.getMessage() for r in caplog.records]
    assert any("denied" in m and "192.0.2.10" in m for m in lines)
    assert any("expired" in m and "192.0.2.11" in m for m in lines)
    assert sum("created" in m for m in lines) == 2
    assert "SECRETHOST" not in caplog.text and denied["user_code"] not in caplog.text
    assert denied["device_code"] not in caplog.text


async def test_no_database(env: Env) -> None:
    env.deps.accounts = None
    with fails(ErrorCode.ACCOUNTS_UNAVAILABLE):
        await env.start()
    with fails(ErrorCode.ACCOUNTS_UNAVAILABLE):
        await env.collect("swd_x")
    with fails(ErrorCode.ACCOUNTS_UNAVAILABLE):
        env.mgr.lookup("BBBB-BBBB", ADMIN)
    with fails(ErrorCode.ACCOUNTS_UNAVAILABLE):
        await env.approve("BBBB-BBBB")
    with fails(ErrorCode.ACCOUNTS_UNAVAILABLE):
        env.mgr.deny("BBBB-BBBB", ADMIN)
    with fails(ErrorCode.ACCOUNTS_UNAVAILABLE):
        env.mgr.list_pending()


# ----- denied and approved entries do not fill the table -----


async def _approve_admin(env: Env, out: dict[str, Any]) -> None:
    await env.approve(out["user_code"], ADMIN, account_id=env.acc.account_id)


@pytest.mark.parametrize(("before", "left"), [(0, 600), (86_000, 400)])
async def test_a_denied_entry_lives_at_most_ten_minutes(
    env: Env, before: int, left: int
) -> None:
    env.mgr = env.manager()
    out = await env.start()
    env.clock.advance(before)
    env.mgr.deny(out["user_code"], ADMIN)
    env.clock.advance(left)
    assert await env.collect(out["device_code"]) == {"status": "expired"}


async def test_denied_entries_are_evicted_first(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sessionweave.device_logins.MAX_OPEN", 3)
    a, b, c = [await env.start(ip=_ip(i)) for i in range(3)]
    env.mgr.deny(c["user_code"], ADMIN)
    d = await env.start(ip=_ip(3))
    assert await env.collect(c["device_code"]) == {"status": "expired"}
    for kept in (a, b, d):
        assert (await env.collect(kept["device_code"]))["status"] == "pending"


async def test_ten_approved_and_uncollected_per_account(env: Env) -> None:
    env.deps.account_max_tokens = 100
    made = [await env.start(ip=_ip(i)) for i in range(11)]
    for out in made[:10]:
        await _approve_admin(env, out)
    with fails(ErrorCode.ACCOUNT_TOKEN_LIMIT):
        await _approve_admin(env, made[10])
    other = await env.accounts.create("Bob")
    spare = await env.start(ip=_ip(20))
    await env.approve(spare["user_code"], ADMIN, account_id=other.account_id)
    assert (await env.collect(made[0]["device_code"]))["status"] == "approved"
    await _approve_admin(env, made[10])


async def test_approved_requests_count_towards_the_token_limit(env: Env) -> None:
    await env.accounts.create_token(env.acc.account_id, "t")
    made = [await env.start(ip=_ip(i)) for i in range(5)]
    got = await asyncio.gather(
        *(_approve_admin(env, out) for out in made), return_exceptions=True)
    errors = [g.code for g in got if isinstance(g, ToolError)]
    assert errors == [ErrorCode.ACCOUNT_TOKEN_LIMIT] * (len(made) + 1 - 3)


async def test_a_cancelled_collect_never_leaves_an_unreported_token(env: Env) -> None:
    out = await env.start()
    await _approve_admin(env, out)
    minted, release = asyncio.Event(), asyncio.Event()
    real = env.accounts.create_token

    async def slow(*a: Any, **k: Any) -> Any:
        result = await real(*a, **k)
        minted.set()
        await release.wait()
        return result

    env.accounts.create_token = slow  # type: ignore[method-assign]
    task = asyncio.create_task(env.collect(out["device_code"]))
    await minted.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    await asyncio.sleep(0.1)
    assert len(await env.minted()) == 1
    assert await env.kinds() == ["device_login.approved", "token.created"]
    assert await env.collect(out["device_code"]) == {"status": "expired"}


async def test_open_requests_per_ipv6_site(env: Env) -> None:
    for net in range(5):
        for _ in range(10):
            await env.start(ip=f"2001:db8:1:{net}::1")
        env.clock.advance(1)
    with fails(ErrorCode.DEVICE_LOGIN_LIMIT):
        await env.start(ip="2001:db8:1:99::1")
    await env.start(ip="2001:db8:2::1")
    await env.start(ip="203.0.113.7")


async def test_address_limiters_are_bounded(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sessionweave.device_logins.MAX_ADDRESS_KEYS", 5)
    env.mgr = env.manager()
    for i in range(20):
        await env.collect("swd_nope", ip=_ip(i))
        await env.start(ip=_ip(i))
    assert len(env.mgr._polls._buckets) == 5
    assert len(env.mgr._creations._buckets) == 5


async def test_a_collecting_entry_is_not_evicted(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sessionweave.device_logins.MAX_OPEN", 2)
    first = await env.start(ip=_ip(0))
    await _approve_admin(env, first)
    release = asyncio.Event()
    real = env.accounts.create_token

    async def slow(*a: Any, **k: Any) -> Any:
        await release.wait()
        return await real(*a, **k)

    env.accounts.create_token = slow  # type: ignore[method-assign]
    task = asyncio.create_task(env.collect(first["device_code"]))
    await asyncio.sleep(0.05)
    second = await env.start(ip=_ip(1))
    third = await env.start(ip=_ip(2))  # evicts the pending one, not the collecting one
    assert await env.collect(second["device_code"]) == {"status": "expired"}
    await _approve_admin(env, third)
    with fails(ErrorCode.DEVICE_LOGIN_LIMIT):
        await env.start(ip=_ip(3))
    release.set()
    assert (await task)["status"] == "approved"


@pytest.mark.parametrize("end", ["revoked", "expired"])
async def test_approvals_of_an_ended_token_do_not_count(env: Env, end: str) -> None:
    env.deps.account_max_tokens = 100
    made = [await env.start(ip=_ip(i)) for i in range(11)]
    for out in made[:10]:
        await env.approve(out["user_code"])
    assert env.owner.token_id is not None
    if end == "revoked":
        await env.accounts.revoke_token(env.acc.account_id, env.owner.token_id)
    else:
        await env.accounts._write_conn().execute(
            "UPDATE account_tokens SET expires_at = 1 WHERE token_id = ?",
            (env.owner.token_id,))
    await _approve_admin(env, made[10])  # not the eleventh: the ten are gone
    assert await env.collect(made[0]["device_code"]) == {"status": "expired"}
    assert (await env.collect(made[10]["device_code"]))["status"] == "approved"


async def test_approvals_of_an_ended_token_leave_the_token_limit(env: Env) -> None:
    env.deps.account_max_tokens = 3
    made = [await env.start(ip=_ip(i)) for i in range(3)]
    for out in made[:2]:
        await env.approve(out["user_code"])
    assert env.owner.token_id is not None
    await env.accounts.revoke_token(env.acc.account_id, env.owner.token_id)
    await _approve_admin(env, made[2])


@pytest.mark.parametrize("stalled", ["token inserted", "recording the event"])
async def test_a_token_being_made_counts_once(
    env: Env, monkeypatch: pytest.MonkeyPatch, stalled: str
) -> None:
    env.deps.account_max_tokens = 3  # the Cockpit's, the one being made, one more
    first, second = await env.start(), await env.start()
    await _approve_admin(env, first)
    reached, release = asyncio.Event(), asyncio.Event()
    owner, name = (
        (env.accounts, "create_token") if stalled == "token inserted" else (env.events, "emit"))
    real = getattr(owner, name)

    async def slow(*a: Any, **k: Any) -> Any:
        result = await real(*a, **k)
        if stalled == "token inserted" or a[1] == "token.created":
            reached.set()
            await release.wait()
        return result

    monkeypatch.setattr(owner, name, slow)
    collect = asyncio.create_task(env.collect(first["device_code"]))
    await reached.wait()
    approve = asyncio.create_task(_approve_admin(env, second))
    await asyncio.sleep(0.2)
    release.set()
    await approve
    assert (await collect)["status"] == "approved"


async def test_a_token_being_made_is_never_missed(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    env.deps.account_max_tokens = 2  # full: the Cockpit's and the approved machine
    first, second = await env.start(), await env.start()
    await _approve_admin(env, first)
    real = env.accounts.list_tokens
    collects: list[asyncio.Task[Any]] = []

    async def list_then_collect(account_id: str) -> Any:
        tokens = await real(account_id)
        if not collects:  # the token appears after the approval has read them
            collects.append(asyncio.create_task(env.collect(first["device_code"])))
            await asyncio.sleep(0.2)
        return tokens

    monkeypatch.setattr(env.accounts, "list_tokens", list_then_collect)
    with fails(ErrorCode.ACCOUNT_TOKEN_LIMIT):
        await _approve_admin(env, second)
    assert (await collects[0])["status"] == "approved"


async def test_a_revocation_queued_before_the_insert_wins(env: Env) -> None:
    out = await env.start()
    await env.approve(out["user_code"])
    assert env.owner.token_id is not None
    lock = env.accounts._store._write_tx_lock
    await lock.acquire()
    revoke = asyncio.create_task(
        env.accounts.revoke_token(env.acc.account_id, env.owner.token_id))
    await asyncio.sleep(0.05)  # first in the queue
    collect = asyncio.create_task(env.collect(out["device_code"]))
    await asyncio.sleep(0.2)  # everything it checks before writing is done
    lock.release()
    await revoke
    assert await collect == {"status": "expired"}
    assert await env.minted() == []


@pytest.mark.parametrize("ip", [
    "evil\nERROR forged line", "fe80::1%eth0\nERROR forged line", "203.0.113.7:5555", "",
])
async def test_only_an_ip_address_is_logged(
    env: Env, caplog: pytest.LogCaptureFixture, ip: str
) -> None:
    """The address comes from a header when a proxy is trusted."""
    caplog.set_level(logging.INFO, logger="sessionweave.device_logins")
    out = await env.start(ip=ip)
    env.mgr.deny(out["user_code"], ADMIN)
    await env.start(ip=ip)
    env.clock.advance(90_000)
    env.mgr.list_pending()
    lines = [r.getMessage() for r in caplog.records]
    assert lines == [
        "device login created: address=unknown", "device login denied: address=unknown",
        "device login created: address=unknown", "device login expired: address=unknown",
    ]


async def test_denied_requests_do_not_count_as_open(env: Env) -> None:
    for _ in range(10):
        out = await env.start()
        env.mgr.deny(out["user_code"], ADMIN)
    env.clock.advance(61)  # creations per minute
    for _ in range(10):
        await env.start()
    env.clock.advance(61)
    with fails(ErrorCode.DEVICE_LOGIN_LIMIT):
        await env.start()


@pytest.mark.parametrize("who", ["owner", "admin"])
async def test_an_account_disabled_as_the_token_is_written_gets_none(
    env: Env, monkeypatch: pytest.MonkeyPatch, who: str
) -> None:
    out = await env.start()
    if who == "admin":
        await env.approve(out["user_code"], ADMIN, account_id=env.acc.account_id)
    else:
        await env.approve(out["user_code"])
    create = env.accounts.create_token

    async def disabled_first(*args: Any, **kw: Any) -> Any:
        await env.accounts.update(env.acc.account_id, status="disabled")
        return await create(*args, **kw)

    monkeypatch.setattr(env.accounts, "create_token", disabled_first)
    try:
        assert (await env.collect(out["device_code"]))["status"] != "approved"
    except ToolError as exc:
        assert exc.code is ErrorCode.ACCOUNT_NOT_ACTIVE
    assert await env.minted() == []
