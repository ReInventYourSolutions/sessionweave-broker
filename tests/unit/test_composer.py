"""CompositionManager in-process: start paths that integration tests cannot reach."""
from __future__ import annotations

from pathlib import Path

import pytest

from sessionweave.errors import ErrorCode, ToolError
from tests.unit.composer_harness import ORIGIN, core, definition, key, prof, register, start


async def test_sync_coordinator_launch_failure_ends_and_deletes_session(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        register(deps, 1, prof("coord", coordinator=True), broken=True)
        with pytest.raises(ToolError) as e:
            await start(deps, definition(key(1)))
        assert e.value.code is ErrorCode.LAUNCHER_OFFLINE
        store = deps.compositions.store
        assert store is not None
        (c,) = await store.list_for("", "all")
        assert (c.state, c.ended_reason) == ("ended", "coordinator_failed")
        assert deps.registry.get(c.session_id) is None
        assert deps.compositions._live == {} and deps.compositions._by_session == {}


async def test_refusal_creates_no_session(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        register(deps, 1, prof("coord", coordinator=True), prof("obs", max_instances=1))
        deps.launchers.by_key("", key(1)).running["obs"] = 1  # type: ignore[union-attr]
        with pytest.raises(ToolError) as e:
            await start(deps, definition(key(1), [("obs", key(1))]))
        assert e.value.code is ErrorCode.NO_FREE_SLOT
        assert "box/obs (1 of 1 running)" in e.value.message
        assert deps.registry._sessions == {}
        store = deps.compositions.store
        assert store is not None and await store.list_for("", "all") == []


async def test_start_answer_and_brief_members(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        conn = register(deps, 1, prof("coord", coordinator=True), prof("obs"), machine="n1")
        out = await start(deps, definition(key(1), [("obs", key(1))]))
        (order,) = conn.frames("launch")
        assert order["coordinator"] is True and order["composition_id"] == out["composition_id"]
        assert "n1/obs (ops/obs" in order["task"]
        view = await deps.compositions.get(out["composition_id"], out["creator_token"], ORIGIN)
        assert view["brief"] == order["task"] and view["state"] == "starting"
        assert view["coordinator"]["launch_id"] == out["coordinator_launch_id"]


async def test_unavailable_without_store(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        deps.compositions.store = None
        for call in (start(deps, definition(key(1))),
                     deps.compositions.get("cmp_" + "0" * 16, None, ORIGIN),
                     deps.compositions.list("", "all")):
            with pytest.raises(ToolError) as e:
                await call
            assert e.value.code is ErrorCode.COMPOSITIONS_UNAVAILABLE


async def test_concurrent_starts_cannot_exceed_max_active(tmp_path: Path) -> None:
    import asyncio

    async with core(tmp_path) as deps:
        register(deps, 1, prof("coord", coordinator=True, max_instances=10))
        deps.compositions.max_active = 2
        res = await asyncio.gather(*(start(deps, definition(key(1))) for _ in range(5)),
                                   return_exceptions=True)
        ok = [r for r in res if isinstance(r, dict)]
        refused = [r for r in res if isinstance(r, ToolError)]
        assert len(ok) == 2 and len(refused) == 3
        assert all(r.code is ErrorCode.COMPOSITION_LIMIT for r in refused)


async def test_no_tokenless_access_to_ownerless_composition_in_account_mode(
        tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1)))
        cid = out["composition_id"]
        assert (await deps.compositions.get(cid, None, ORIGIN))["composition_id"] == cid
        deps.session_creation = "account"  # e.g. an admin-made composition without owner
        for call in (deps.compositions.get(cid, None, ORIGIN),
                     deps.compositions.close(cid, None, ORIGIN)):
            with pytest.raises(ToolError) as e:
                await call
            assert e.value.code is ErrorCode.COMPOSITION_NOT_FOUND
        assert (await deps.compositions.get(cid, out["creator_token"], ORIGIN))["state"]


async def test_unauthenticated_callers_cannot_tell_live_ended_or_unknown(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        register(deps, 1, prof("coord", coordinator=True, max_instances=3))
        live = await start(deps, definition(key(1)))
        ended = await start(deps, definition(key(1)))
        mgr = deps.compositions
        await mgr.close(ended["composition_id"], ended["creator_token"], ORIGIN)
        deps.session_creation = "account"  # no tokenless reads
        unknown = {"composition_id": "cmp_" + "f" * 16, "session_id": live["session_id"]}
        for out in (live, ended, unknown):
            cid, sid = out["composition_id"], out["session_id"]
            for token in (None, "garbage"):
                calls = [mgr.get(cid, token, ORIGIN), mgr.close(cid, token, ORIGIN),
                         mgr.read_report(cid, token, ORIGIN),
                         mgr.deliver_report(cid, sid, token, partial=False, origin=ORIGIN)]
                for call in calls:
                    with pytest.raises(ToolError) as e:
                        await call
                    assert e.value.code is ErrorCode.COMPOSITION_NOT_FOUND, (out, token)
            deps.auth_limiter._buckets.clear()


async def test_report_text_never_logged_or_stored(
        tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    import logging

    from tests.unit.composer_harness import join_order, settle

    caplog.set_level(logging.DEBUG)
    async with core(tmp_path) as deps:
        conn = register(deps, 1, prof("coord", coordinator=True))
        out = await start(deps, definition(key(1), mode="stays_active"))
        (order,) = conn.frames("launch")
        joined = await join_order(deps, order)
        await settle()
        secret = "SECRET-REPORT-TEXT-0123"
        conn.reports[order["launch_id"]] = f"# {secret}\n".encode()
        mgr = deps.compositions
        await mgr.deliver_report(out["composition_id"], out["session_id"],
                                 joined["participant_token"], partial=False, origin=ORIGIN)
        body = await mgr.read_report(out["composition_id"], out["creator_token"], ORIGIN)
        assert secret in body.text
        await mgr.close(out["composition_id"], out["creator_token"], ORIGIN)
        assert secret not in caplog.text
        store = deps.compositions.store
        assert store is not None
        conn_db = store._store._read_pool[0]
        for table in ("compositions", "composition_changes", "account_events"):
            async with conn_db.execute(f"SELECT * FROM {table}") as cur:
                rows = [tuple(r) async for r in cur]
            assert secret not in repr(rows), table


def test_purpose_size_counts_utf8_bytes_not_escapes() -> None:
    from sessionweave.session import MAX_PURPOSE_BYTES, purpose_size

    text = "é" * 7000  # 14 000 bytes of UTF-8; 42 000 as \\u00e9 escapes
    assert purpose_size({"instructions": text}) < MAX_PURPOSE_BYTES
    assert purpose_size({"x": "\ud800"}) > 0


async def test_non_ascii_goal_and_expected_near_the_limits_start(tmp_path: Path) -> None:
    async with core(tmp_path) as deps:
        register(deps, 1, prof("coord", coordinator=True))
        d = definition(key(1))
        d["goal"] = "é" * 3072      # 6 KiB of UTF-8
        d["expected"] = "€" * 1024  # 3 KiB of UTF-8
        out = await start(deps, d)
        sess = deps.registry.get(out["session_id"])
        assert sess is not None and sess.purpose is not None
        assert sess.purpose["instructions"].startswith("é" * 3072)
        # an update to the same size works too
        await sess.update_purpose(None, dict(sess.purpose))
