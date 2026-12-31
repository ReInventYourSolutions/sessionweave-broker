from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from sessionweave.accounts import AccountStore, ApproverGoneError
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.persistence import PersistenceStore, SessionMetadata


@pytest.mark.asyncio
async def test_expired_and_revoked_tokens_do_not_count(tmp_path: Path) -> None:
    store = PersistenceStore(str(tmp_path / "t.db"))
    await store.init(pool_size=2)
    accounts = AccountStore(store)
    acc = await accounts.create("alice")
    past = int(time.time() * 1000) - 1000
    # An already-expired token cannot be minted via the API, so age one directly.
    _, old = await accounts.create_token(acc.account_id, "old")
    conn = store._write_conn
    assert conn is not None
    await conn.execute(
        "UPDATE account_tokens SET expires_at = ? WHERE token_id = ?", (past, old.token_id)
    )
    _, rev = await accounts.create_token(acc.account_id, "rev")
    await accounts.revoke_token(acc.account_id, rev.token_id)
    await accounts.create_token(acc.account_id, "a", max_tokens=2)
    await accounts.create_token(acc.account_id, "b", max_tokens=2)
    with pytest.raises(ToolError) as ei:
        await accounts.create_token(acc.account_id, "c", max_tokens=2)
    assert ei.value.code is ErrorCode.ACCOUNT_TOKEN_LIMIT
    await store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", ["token limit", "approver gone"])
async def test_a_refused_token_does_not_undo_another_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    """Some writers share the connection without the write lock: their statement,
    queued while a token is being refused, must not be rolled back with it."""
    store = PersistenceStore(str(tmp_path / "t.db"))
    await store.init(pool_size=2)
    try:
        accounts = AccountStore(store)
        acc = await accounts.create("alice")
        _, approver = await accounts.create_token(acc.account_id, "cockpit")
        await store.save_session_metadata(SessionMetadata(
            session_id="s1", config_json="{}", purpose_json="{}", creator_token_hash=b"h",
            persistence_mode="ephemeral", persistence_ttl_seconds=None, created_at=1,
            last_activity_at=1, relay_epoch_at_create=1))
        kwargs: dict[str, Any] = {"max_tokens": 1}
        if refusal == "approver gone":
            await accounts.revoke_token(acc.account_id, approver.token_id)
            kwargs = {"approved_by": approver.token_id}
        else:
            await accounts.create_token(acc.account_id, "second")
        conn = store._write_conn
        assert conn is not None
        real = conn.execute
        others: list[asyncio.Task[None]] = []

        def execute(sql: str, *args: Any) -> Any:
            if "account_tokens" in sql and not others:  # queued right after this statement
                others.append(asyncio.ensure_future(store.set_suspended("s1", True)))
            return real(sql, *args)

        monkeypatch.setattr(conn, "execute", execute)
        with pytest.raises(ApproverGoneError if refusal == "approver gone" else ToolError):
            await accounts.create_token(acc.account_id, "refused", **kwargs)
        await others[0]
        monkeypatch.undo()
        async with conn.execute("SELECT suspended FROM sessions WHERE session_id = 's1'") as cur:
            assert await cur.fetchone() == (1,)
        assert "refused" not in [t.label for t in await accounts.list_tokens(acc.account_id)]
    finally:
        await store.close()
