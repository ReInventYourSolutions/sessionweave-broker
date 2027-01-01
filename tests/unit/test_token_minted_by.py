"""An account token remembers the ordinary token that made it (``minted_by``):
revoking a token revokes everything made with it, at any depth."""
from __future__ import annotations

import asyncio
import importlib.resources as ir
import sqlite3
import time
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from sessionweave.access import hash_token
from sessionweave.accounts import AccountStore, ApproverGoneError
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.persistence import PersistenceStore, _statements


@pytest.fixture
async def accounts(tmp_path: Path) -> AsyncIterator[AccountStore]:
    store = PersistenceStore(str(tmp_path / "t.db"))
    await store.init(pool_size=2)
    yield AccountStore(store)
    await store.close()


def _now() -> int:
    return int(time.time() * 1000)


async def _mint(accounts: AccountStore, aid: str, label: str, parent: str | None = None) -> str:
    _, meta = await accounts.create_token(aid, label, approved_by=parent, minted_by=parent)
    return meta.token_id


async def _active(accounts: AccountStore, aid: str) -> set[str]:
    return {t.label for t in await accounts.list_tokens(aid) if t.revoked_at is None}


async def test_revoking_a_token_revokes_what_it_made_at_any_depth(
    accounts: AccountStore,
) -> None:
    aid = (await accounts.create("Alice")).account_id
    a = await _mint(accounts, aid, "a")
    b = await _mint(accounts, aid, "b", a)
    await _mint(accounts, aid, "c", b)
    await _mint(accounts, aid, "c2", b)
    other = await _mint(accounts, aid, "other")
    await _mint(accounts, aid, "other-child", other)

    token, revoked = await accounts.revoke_token_tree(aid, a)
    assert token.token_id == a and token.revoked_at is not None
    assert sorted(label for _, label in revoked) == ["a", "b", "c", "c2"]
    assert await _active(accounts, aid) == {"other", "other-child"}
    listed = {t.label: t.to_public()["minted_by"] for t in await accounts.list_tokens(aid)}
    assert listed["a"] is None and listed["b"] == a and listed["c"] == b
    # Again: nothing changes, nothing is reported.
    assert (await accounts.revoke_token_tree(aid, a))[1] == []


async def test_revoking_the_middle_leaves_the_parent(accounts: AccountStore) -> None:
    aid = (await accounts.create("Alice")).account_id
    a = await _mint(accounts, aid, "a")
    b = await _mint(accounts, aid, "b", a)
    await _mint(accounts, aid, "c", b)
    await accounts.revoke_token(aid, b)
    assert await _active(accounts, aid) == {"a"}
    # A revoked token in the middle does not hide what hangs under it.
    await accounts.revoke_token(aid, a)
    assert await _active(accounts, aid) == set()


async def test_an_unknown_id_and_another_account_are_untouched(accounts: AccountStore) -> None:
    aid = (await accounts.create("Alice")).account_id
    bid = (await accounts.create("Bob")).account_id
    a = await _mint(accounts, aid, "a")
    for account, token_id in ((bid, a), (aid, "nope")):
        with pytest.raises(ToolError) as info:
            await accounts.revoke_token_tree(account, token_id)
        assert info.value.code is ErrorCode.TOKEN_NOT_FOUND
    assert await _active(accounts, aid) == {"a"}


async def test_the_one_replacement_is_kept_and_goes_with_the_next_revoke(
    accounts: AccountStore,
) -> None:
    aid = (await accounts.create("Alice")).account_id
    a = await _mint(accounts, aid, "a")
    await _mint(accounts, aid, "old-child", a)
    new = await _mint(accounts, aid, "new", a)
    await accounts.revoke_token_tree(aid, a, keep=new)
    assert await _active(accounts, aid) == {"new"}
    _, revoked = await accounts.revoke_token_tree(aid, a)
    assert [label for _, label in revoked] == ["new"]


async def test_a_revoked_parent_makes_nothing(accounts: AccountStore) -> None:
    aid = (await accounts.create("Alice")).account_id
    a = await _mint(accounts, aid, "a")
    await accounts.revoke_token(aid, a)
    with pytest.raises(ApproverGoneError):
        await _mint(accounts, aid, "b", a)
    assert [t.label for t in await accounts.list_tokens(aid)] == ["a"]


@pytest.mark.parametrize("head_start", range(6))
async def test_minting_while_the_parent_is_revoked(
    accounts: AccountStore, head_start: int
) -> None:
    aid = (await accounts.create("Alice")).account_id
    a = await _mint(accounts, aid, "a")
    b = await _mint(accounts, aid, "b", a)

    async def revoke() -> None:
        for _ in range(head_start):
            await asyncio.sleep(0)
        await accounts.revoke_token(aid, a)

    async def mint(i: int) -> None:
        for _ in range(i):
            await asyncio.sleep(0)
        try:
            await _mint(accounts, aid, f"c{i}", b)
        except ApproverGoneError:
            pass

    await asyncio.gather(revoke(), *(mint(i) for i in range(12)))
    assert await _active(accounts, aid) == set()


async def test_a_disabled_account_gets_no_token_when_asked_to_check(
    accounts: AccountStore,
) -> None:
    aid = (await accounts.create("Alice")).account_id
    await accounts.update(aid, status="disabled")
    with pytest.raises(ToolError) as info:
        await accounts.create_token(aid, "x", require_active=True)
    assert info.value.code is ErrorCode.ACCOUNT_NOT_ACTIVE
    assert await accounts.list_tokens(aid) == []


async def test_an_existing_database_gets_the_column_and_no_parents(tmp_path: Path) -> None:
    path = str(tmp_path / "old.db")
    pkg = ir.files("sessionweave.persistence_migrations")
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE _migrations (version INTEGER PRIMARY KEY,"
               " applied_at INTEGER NOT NULL) STRICT")
    for name in sorted(f.name for f in pkg.iterdir() if f.name.endswith(".sql")):
        version = int(name.split("_", 1)[0])
        if version > 11:
            continue
        for statement in _statements((pkg / name).read_text(encoding="utf-8")):
            db.execute(statement)
        db.execute("INSERT INTO _migrations VALUES (?, 1)", (version,))
    db.execute("INSERT INTO accounts (account_id, name, status, contact, created_by,"
               " created_at) VALUES ('acc_old', 'Old', 'active', NULL, 'admin', 1)")
    db.execute("INSERT INTO account_tokens (token_id, account_id, token_hash, label,"
               " created_at, network_policy, approved_networks) VALUES"
               " ('t1', 'acc_old', ?, 'old', 1, 'any', '[]')", (hash_token("swa_old"),))
    db.commit()
    db.close()

    store = PersistenceStore(path)
    await store.init(pool_size=1)
    try:
        accounts = AccountStore(store)
        (token,) = await accounts.list_tokens("acc_old")
        assert token.to_public()["minted_by"] is None
        assert (await accounts.match_token("swa_old", _now())) is not None
        child = await _mint(accounts, "acc_old", "child", "t1")
        await accounts.revoke_token("acc_old", "t1")
        assert (await accounts.get_token("acc_old", child)).revoked_at is not None
    finally:
        await store.close()
