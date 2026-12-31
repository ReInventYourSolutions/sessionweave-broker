"""SQLite-backed persistence store for sessions.

Single writer connection + a read pool. WAL mode for concurrent reads
during writes. Schema migrations are plain SQL files in
``persistence_migrations/``. All public methods are async.
"""

from __future__ import annotations

import asyncio
import importlib.resources as ir
import re
import sqlite3
import time
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import aiosqlite

from sessionweave.access import IssuedToken, SessionAuth

_UPSERT_PARTICIPANT_SQL = (
    "INSERT INTO participants (session_id, participant_id, snapshot_json,"
    " last_seen_seq, joined_at, left_at) VALUES (?, ?, ?, ?, ?, NULL)"
    " ON CONFLICT(session_id, participant_id) DO UPDATE SET"
    " snapshot_json = excluded.snapshot_json,"
    " last_seen_seq = excluded.last_seen_seq,"
    " left_at = NULL"
)


@dataclass(slots=True, frozen=True)
class ParticipantUpsert:
    """A participant row written inside ``persist_event_atomic``'s transaction."""

    participant_id: str
    snapshot: dict[str, Any]
    last_seen_seq: int
    joined_at: int  # unix ms


@dataclass(slots=True, frozen=True)
class SessionMetadata:
    session_id: str
    config_json: str
    purpose_json: str | None
    creator_token_hash: bytes
    persistence_mode: str  # 'ttl' | 'until_deleted'
    persistence_ttl_seconds: int | None
    created_at: int  # unix ms
    last_activity_at: int  # unix ms
    relay_epoch_at_create: int
    owner_account_id: str | None = None


@dataclass(slots=True, frozen=True)
class EventsPage:
    events: list[dict[str, Any]]
    next_cursor: int | None
    has_more: bool


@dataclass(slots=True, frozen=True)
class SessionSnapshot:
    session_id: str
    config_json: str
    purpose_json: str | None
    creator_token_hash: bytes
    persistence_mode: str
    persistence_ttl_seconds: int | None
    created_at: int
    last_activity_at: int
    ended_at: int | None
    ended_reason: str | None
    relay_epoch_at_create: int
    owner_account_id: str | None
    suspended: bool
    participants: list[dict[str, Any]]
    inflight: dict[str, dict[str, Any]]
    buffered: list[dict[str, Any]]
    # Highest observed seq in `events` for this session. Used by
    # ``Session.from_snapshot`` to resume ``_event_seq`` so the next
    # event dispatched after hydrate doesn't collide with an existing
    # row (which would raise SQLITE_CONSTRAINT on the (session_id, seq)
    # PK). For sessions that never recorded any event this is 0.
    max_event_seq: int
    tokens: list[IssuedToken] = field(default_factory=list)
    coordinator_id: str | None = None
    # Payloads of persisted ``supervisor.note`` events (note registry).
    notes: list[dict[str, Any]] = field(default_factory=list)


@asynccontextmanager
async def write_tx(
    conn: aiosqlite.Connection, begin: str = "BEGIN IMMEDIATE",
) -> AsyncIterator[None]:
    """One explicit transaction on the write connection (the caller holds
    ``_write_tx_lock``): ``begin`` ... ``COMMIT``, or ROLLBACK on any exception,
    cancellation included.

    A cancelled ``await conn.execute(...)`` does not stop the statement: it is
    already queued on aiosqlite's worker thread and still runs, in order, before
    the ROLLBACK queued here. So a cancel on ``begin`` still opens the
    transaction (BEGIN sits inside the ``try`` so it is rolled back), and a
    cancel during ``COMMIT`` may still have committed: cancelled is not the
    same as not written. The ROLLBACK then has nothing to roll back, and its
    "no transaction is active" error must not replace the original exception:
    a ``CancelledError`` turned into an ``OperationalError`` is swallowed by
    callers that log ordinary errors (the sweep loop did, and the lifespan
    shutdown then waited on it forever). A ROLLBACK that fails while the
    transaction is still open is raised (the connection is stuck), and a
    closed connection (aiosqlite's ``ValueError``) keeps the original too."""
    try:
        await conn.execute(begin)
        yield
        await conn.execute("COMMIT")
    except BaseException:
        try:
            await conn.execute("ROLLBACK")
        except ValueError:
            pass  # connection closed: nothing to roll back on
        except aiosqlite.Error:
            if _in_transaction(conn):
                raise
        raise


# One pass, without backtracking: a comment starts in one way and ends in one way.
# An unclosed comment is matched too (to the end, group 1 empty): searching for
# its end again from every "/*" inside it would take quadratic time.
_COMMENT = re.compile(r"--[^\n]*|/\*.*?(?:(\*/)|\Z)", re.DOTALL)


def _statements(script: str) -> Iterator[str]:
    """The statements of a migration, one by one: ``executescript`` would commit
    the transaction they must run in. Raises when the last one has no semicolon:
    it must not be dropped, nor passed for complete."""
    *parts, tail = script.split(";")
    buffer = ""
    for part in parts:
        buffer += part + ";"
        if sqlite3.complete_statement(buffer):
            yield buffer
            buffer = ""
    # A trailing comment's semicolons leave it unfinished in the buffer.
    rest = _COMMENT.sub(
        lambda m: " " if m[1] or m[0].startswith("--") else "unclosed", buffer + tail)
    if rest.replace(";", " ").strip():
        raise ValueError("a migration ends with a statement that has no semicolon")


def _in_transaction(conn: aiosqlite.Connection) -> bool:
    try:
        return conn.in_transaction
    except ValueError:  # closed
        return False


class PersistenceStore:
    def __init__(self, path: str) -> None:
        self._path = path
        self._write_conn: aiosqlite.Connection | None = None
        self._read_pool: list[aiosqlite.Connection] = []
        # SQLite refuses nested transactions on a single connection: a
        # second BEGIN while the first transaction is still open raises
        # ``sqlite3.OperationalError: cannot start a transaction within
        # a transaction``. Because every relay write goes through the
        # one ``_write_conn``, two coroutines that call
        # ``persist_event_atomic`` (or one ``persist_event_atomic``
        # racing ``delete_session``) at the same time trigger exactly
        # that error. This lock serialises the BEGIN/COMMIT/ROLLBACK
        # sequences; non-transactional single-statement writes
        # (autocommit because we opened the connection with
        # ``isolation_level=None``) don't take the lock and run in
        # whatever interleaving aiosqlite's worker thread allows.
        self._write_tx_lock: asyncio.Lock = asyncio.Lock()

    async def init(self, pool_size: int = 4) -> None:
        try:
            await self._open(pool_size)
        except BaseException:
            # An open connection's thread would keep a failed process alive.
            await self.close()
            raise

    async def _open(self, pool_size: int) -> None:
        self._write_conn = await aiosqlite.connect(self._path, isolation_level=None)
        await self._apply_pragmas(self._write_conn)
        await self._apply_migrations(self._write_conn)
        for _ in range(pool_size):
            conn = await aiosqlite.connect(self._path)
            self._read_pool.append(conn)
            await self._apply_pragmas(conn)

    async def close(self) -> None:
        # Under the write lock: a transaction in flight finishes (COMMIT or
        # ROLLBACK) before the connection goes away.
        async with self._write_tx_lock:
            if self._write_conn is not None:
                try:
                    await self._write_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                except aiosqlite.Error:
                    pass
                await self._write_conn.close()
                self._write_conn = None
        for conn in self._read_pool:
            await conn.close()
        self._read_pool = []

    async def _apply_pragmas(self, conn: aiosqlite.Connection) -> None:
        await conn.execute("PRAGMA journal_mode = WAL")
        await conn.execute("PRAGMA synchronous = NORMAL")
        await conn.execute("PRAGMA temp_store = MEMORY")
        await conn.execute("PRAGMA mmap_size = 268435456")
        await conn.execute("PRAGMA foreign_keys = ON")

    async def _apply_migrations(self, conn: aiosqlite.Connection) -> None:
        pkg = ir.files("sessionweave.persistence_migrations")
        files = sorted(
            f.name for f in pkg.iterdir()
            if f.name.endswith(".sql") and f.name[0].isdigit()
        )
        # One write transaction from reading what is applied to recording it: a
        # second process starting now waits here, then finds nothing to do, and
        # a failure leaves no migration half done.
        async with self._write_tx_lock, write_tx(conn):
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS _migrations ("
                "  version    INTEGER PRIMARY KEY,"
                "  applied_at INTEGER NOT NULL"
                ") STRICT"
            )
            async with conn.execute("SELECT version FROM _migrations") as cur:
                applied = {row[0] async for row in cur}
            for fname in files:
                version = int(fname.split("_", 1)[0])
                if version in applied:
                    continue
                for statement in _statements((pkg / fname).read_text(encoding="utf-8")):
                    await conn.execute(statement)
                await conn.execute(
                    "INSERT INTO _migrations(version, applied_at) VALUES (?, ?)",
                    (version, int(time.time() * 1000)),
                )

    # ----- broker values -----

    async def meta_get_or_create(self, key: str, factory: Callable[[], str]) -> str:
        """The stored value of ``key``; the first time, ``factory()`` is stored."""
        assert self._write_conn is not None
        async with self._write_tx_lock, write_tx(self._write_conn):
            async with self._write_conn.execute(
                "SELECT value FROM broker_meta WHERE key = ?", (key,)
            ) as cur:
                row = await cur.fetchone()
            if row is not None:
                return str(row[0])
            value = factory()
            await self._write_conn.execute(
                "INSERT INTO broker_meta (key, value) VALUES (?, ?)", (key, value)
            )
            return value

    # ----- sessions table CRUD -----

    async def save_session_metadata(self, meta: SessionMetadata) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "INSERT INTO sessions ("
            " session_id, config_json, purpose_json, creator_token_hash,"
            " persistence_mode, persistence_ttl_seconds,"
            " created_at, last_activity_at,"
            " ended_at, ended_reason, relay_epoch_at_create, owner_account_id"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)",
            (
                meta.session_id, meta.config_json, meta.purpose_json,
                meta.creator_token_hash, meta.persistence_mode,
                meta.persistence_ttl_seconds,
                meta.created_at, meta.last_activity_at,
                meta.relay_epoch_at_create, meta.owner_account_id,
            ),
        )

    async def set_suspended(self, sid: str, suspended: bool) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "UPDATE sessions SET suspended = ? WHERE session_id = ?",
            (1 if suspended else 0, sid),
        )

    async def find_owned(self, account_id: str) -> list[str]:
        """Live (not ended) sessions owned by the account."""
        return await self._owned(account_id, include_ended=False)

    async def find_owned_all(self, account_id: str) -> list[str]:
        """All sessions owned by the account, ended ones included."""
        return await self._owned(account_id, include_ended=True)

    async def _owned(self, account_id: str, *, include_ended: bool) -> list[str]:
        if not self._read_pool:
            return []
        sql = "SELECT session_id FROM sessions WHERE owner_account_id = ?"
        if not include_ended:
            sql += " AND ended_at IS NULL"
        async with self._read_pool[0].execute(sql + " ORDER BY created_at", (account_id,)) as cur:
            return [sid async for (sid,) in cur]

    async def owned_summaries(
        self, account_id: str
    ) -> list[tuple[str, bool, str | None]]:
        """(session_id, suspended, purpose_json) of the account's live sessions."""
        if not self._read_pool:
            return []
        async with self._read_pool[0].execute(
            "SELECT session_id, suspended, purpose_json FROM sessions"
            " WHERE owner_account_id = ? AND ended_at IS NULL ORDER BY created_at",
            (account_id,),
        ) as cur:
            return [(sid, bool(susp), purpose) async for sid, susp, purpose in cur]

    async def exists(self, sid: str) -> bool:
        if not self._read_pool:
            return False
        conn = self._read_pool[0]
        async with conn.execute(
            "SELECT 1 FROM sessions WHERE session_id = ? LIMIT 1", (sid,)
        ) as cur:
            row = await cur.fetchone()
            return row is not None

    async def mark_session_ended(self, sid: str, reason: str, ended_at: int) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "UPDATE sessions SET ended_at = ?, ended_reason = ? WHERE session_id = ?",
            (ended_at, reason, sid),
        )

    async def delete_session(self, sid: str) -> None:
        assert self._write_conn is not None
        async with self._write_tx_lock:
            async with write_tx(self._write_conn, "BEGIN"):
                await self._write_conn.execute(
                    "DELETE FROM buffered_notifications WHERE session_id = ?", (sid,))
                await self._write_conn.execute(
                    "DELETE FROM inflight_commands WHERE session_id = ?", (sid,))
                await self._write_conn.execute(
                    "DELETE FROM participants WHERE session_id = ?", (sid,))
                await self._write_conn.execute(
                    "DELETE FROM events WHERE session_id = ?", (sid,))
                await self._write_conn.execute(
                    "DELETE FROM session_tokens WHERE session_id = ?", (sid,))
                await self._write_conn.execute(
                    "DELETE FROM sessions WHERE session_id = ?", (sid,))

    async def update_last_activity(self, sid: str, last_activity_at: int) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "UPDATE sessions SET last_activity_at = ? WHERE session_id = ?",
            (last_activity_at, sid),
        )

    # ----- events table -----

    async def persist_event_atomic(
        self, *, sid: str, seq: int, kind: str, payload: dict[str, Any], ts: int,
        inflight_upsert: tuple[str, dict[str, Any]] | None = None,
        inflight_complete: str | None = None,
        buffered_pids: tuple[str, ...] | list[str] = (),
        participant_upserts: Sequence[ParticipantUpsert] = (),
    ) -> None:
        """Write one event and its side records in a single transaction.

        ``participant_upserts`` lets a state change caused by the event (a
        supervisor order pausing a participant) commit or roll back together
        with it, so the disk never holds a state without its cause.
        """
        import json as _json
        assert self._write_conn is not None
        async with self._write_tx_lock:
            async with write_tx(self._write_conn, "BEGIN"):
                await self._write_conn.execute(
                    "INSERT INTO events (session_id, seq, kind, payload_json, ts)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (sid, seq, kind, _json.dumps(payload, separators=(",", ":")), ts),
                )
                for up in participant_upserts:
                    await self._write_conn.execute(
                        _UPSERT_PARTICIPANT_SQL,
                        (sid, up.participant_id,
                         _json.dumps(up.snapshot, separators=(",", ":")),
                         up.last_seen_seq, up.joined_at),
                    )
                if inflight_upsert is not None:
                    cid, tracker = inflight_upsert
                    await self._write_conn.execute(
                        "INSERT INTO inflight_commands"
                        " (session_id, command_id, tracker_json, created_at)"
                        " VALUES (?, ?, ?, ?)"
                        " ON CONFLICT(session_id, command_id)"
                        " DO UPDATE SET tracker_json = excluded.tracker_json",
                        (sid, cid, _json.dumps(tracker, separators=(",", ":")), ts),
                    )
                if inflight_complete is not None:
                    await self._write_conn.execute(
                        "DELETE FROM inflight_commands WHERE session_id = ? AND command_id = ?",
                        (sid, inflight_complete),
                    )
                for pid in buffered_pids:
                    await self._write_conn.execute(
                        "INSERT OR IGNORE INTO buffered_notifications"
                        " (session_id, participant_id, seq) VALUES (?, ?, ?)",
                        (sid, pid, seq),
                    )
                await self._write_conn.execute(
                    "UPDATE sessions SET last_activity_at = ? WHERE session_id = ?",
                    (ts, sid),
                )

    async def lookup_seq_by_command_id(self, sid: str, command_id: str) -> int | None:
        if not self._read_pool:
            return None
        async with self._read_pool[0].execute(
            "SELECT seq FROM events WHERE session_id = ?"
            " AND json_extract(payload_json, '$.command_id') = ?"
            " AND kind = 'command.received' LIMIT 1",
            (sid, command_id),
        ) as cur:
            row = await cur.fetchone()
            return row[0] if row else None

    async def fetch_events(
        self, *, sid: str,
        after_seq: int | None = None,
        before_seq: int | None = None,
        kinds: tuple[str, ...] | list[str] | None = None,
        participant_ids: tuple[str, ...] | list[str] | None = None,
        limit: int = 200, order: str = "asc",
    ) -> EventsPage:
        import json as _json
        clauses = ["session_id = ?"]
        params: list[Any] = [sid]
        if after_seq is not None:
            clauses.append("seq > ?")
            params.append(after_seq)
        if before_seq is not None:
            clauses.append("seq < ?")
            params.append(before_seq)
        if kinds:
            placeholders = ",".join("?" for _ in kinds)
            clauses.append(f"kind IN ({placeholders})")
            params.extend(kinds)
        order_sql = "ASC" if order == "asc" else "DESC"
        query = (
            f"SELECT seq, kind, payload_json, ts FROM events"
            f" WHERE {' AND '.join(clauses)} ORDER BY seq {order_sql} LIMIT ?"
        )
        params.append(limit + 1)
        conn = self._read_pool[0] if self._read_pool else self._write_conn
        assert conn is not None
        events: list[dict[str, Any]] = []
        async with conn.execute(query, tuple(params)) as cur:
            async for seq, kind, payload_json, ts in cur:
                events.append({
                    "seq": seq, "kind": kind, "ts": ts,
                    "payload": _json.loads(payload_json),
                })
        has_more = len(events) > limit
        if has_more:
            events = events[:limit]
        if participant_ids:
            allowed = set(participant_ids)
            def _matches(e: dict[str, Any]) -> bool:
                p = e["payload"]
                if p.get("sender_id") in allowed:
                    return True
                recipients = p.get("recipients") or p.get("responders") or []
                return any(r in allowed for r in recipients)
            events = [e for e in events if _matches(e)]
        next_cursor = events[-1]["seq"] if events else None
        return EventsPage(events=events, next_cursor=next_cursor, has_more=has_more)

    # ----- participants table -----

    async def upsert_participant(self, sid: str, pid: str, snapshot: dict[str, Any],
                                  last_seen_seq: int, joined_at: int) -> None:
        import json as _json
        assert self._write_conn is not None
        await self._write_conn.execute(
            _UPSERT_PARTICIPANT_SQL,
            (sid, pid, _json.dumps(snapshot, separators=(",", ":")),
             last_seen_seq, joined_at),
        )

    async def soft_delete_participant(self, sid: str, pid: str, left_at: int) -> None:
        assert self._write_conn is not None
        # Under the lock like the token writes: a concurrent transaction's
        # ROLLBACK on the shared write connection must not undo a departure.
        async with self._write_tx_lock:
            await self._write_conn.execute(
                "UPDATE participants SET left_at = ? WHERE session_id = ? AND participant_id = ?",
                (left_at, sid, pid),
            )

    async def ack_participant(self, sid: str, pid: str, last_seen_seq: int) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "UPDATE participants SET last_seen_seq = ?"
            " WHERE session_id = ? AND participant_id = ?",
            (last_seen_seq, sid, pid),
        )

    async def update_session_purpose(self, sid: str, purpose_json: str | None) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "UPDATE sessions SET purpose_json = ? WHERE session_id = ?",
            (purpose_json, sid),
        )

    async def update_session_coordinator(self, sid: str, coordinator_id: str | None) -> None:
        assert self._write_conn is not None
        await self._write_conn.execute(
            "UPDATE sessions SET coordinator_id = ? WHERE session_id = ?",
            (coordinator_id, sid),
        )

    async def remove_buffered_through(self, sid: str, pid: str,
                                       max_seq_inclusive: int) -> int:
        assert self._write_conn is not None
        cur = await self._write_conn.execute(
            "DELETE FROM buffered_notifications WHERE session_id = ?"
            " AND participant_id = ? AND seq <= ?",
            (sid, pid, max_seq_inclusive),
        )
        return cur.rowcount or 0

    # ----- load_session -----

    async def load_session(self, sid: str) -> SessionSnapshot | None:
        import json as _json
        if not self._read_pool:
            return None
        conn = self._read_pool[0]
        async with conn.execute(
            "SELECT config_json, purpose_json, creator_token_hash, persistence_mode,"
            " persistence_ttl_seconds, created_at, last_activity_at, ended_at,"
            " ended_reason, relay_epoch_at_create, owner_account_id, suspended,"
            " coordinator_id"
            " FROM sessions WHERE session_id = ?",
            (sid,),
        ) as cur:
            srow = await cur.fetchone()
        if srow is None:
            return None
        participants: list[dict[str, Any]] = []
        async with conn.execute(
            "SELECT participant_id, snapshot_json, last_seen_seq, joined_at"
            " FROM participants WHERE session_id = ? AND left_at IS NULL",
            (sid,),
        ) as cur:
            async for pid, snap_json, last_seen_seq, joined_at in cur:
                participants.append({
                    "participant_id": pid,
                    "snapshot": _json.loads(snap_json),
                    "last_seen_seq": last_seen_seq,
                    "joined_at": joined_at,
                })
        inflight: dict[str, dict[str, Any]] = {}
        async with conn.execute(
            "SELECT command_id, tracker_json FROM inflight_commands WHERE session_id = ?",
            (sid,),
        ) as cur:
            async for cid, tj in cur:
                inflight[cid] = _json.loads(tj)
        buffered: list[dict[str, Any]] = []
        async with conn.execute(
            "SELECT b.participant_id, b.seq, e.kind, e.payload_json"
            " FROM buffered_notifications b"
            " JOIN events e ON e.session_id = b.session_id AND e.seq = b.seq"
            " WHERE b.session_id = ? ORDER BY b.participant_id, b.seq",
            (sid,),
        ) as cur:
            async for pid, seq, kind, payload_json in cur:
                buffered.append({
                    "participant_id": pid, "seq": seq, "kind": kind,
                    "payload": _json.loads(payload_json),
                })
        # Highest seq in `events` for this session — used by
        # ``Session.from_snapshot`` to resume ``_event_seq`` even when
        # ``buffered`` is empty (push-only sessions that went cold with
        # all subscribers caught up still have rows in `events`).
        async with conn.execute(
            "SELECT COALESCE(MAX(seq), 0) FROM events WHERE session_id = ?",
            (sid,),
        ) as cur:
            _max_row = await cur.fetchone()
            assert _max_row is not None
            (max_event_seq,) = _max_row
        notes: list[dict[str, Any]] = []
        async with conn.execute(
            "SELECT payload_json FROM events WHERE session_id = ?"
            " AND kind = 'supervisor.note' ORDER BY seq",
            (sid,),
        ) as cur:
            async for (payload_json,) in cur:
                notes.append(_json.loads(payload_json))
        return SessionSnapshot(
            session_id=sid,
            config_json=srow[0], purpose_json=srow[1],
            creator_token_hash=srow[2], persistence_mode=srow[3],
            persistence_ttl_seconds=srow[4],
            created_at=srow[5], last_activity_at=srow[6],
            ended_at=srow[7], ended_reason=srow[8],
            relay_epoch_at_create=srow[9],
            owner_account_id=srow[10], suspended=bool(srow[11]),
            coordinator_id=srow[12],
            participants=participants, inflight=inflight, buffered=buffered,
            max_event_seq=int(max_event_seq or 0),
            tokens=await self.load_tokens(sid),
            notes=notes,
        )

    # ----- session credentials -----

    async def save_token(self, sid: str, t: IssuedToken) -> None:
        assert self._write_conn is not None
        # Token writes share the autocommit write connection with the
        # BEGIN..COMMIT/ROLLBACK transactions; outside the lock a concurrent
        # ROLLBACK could undo them (a lost revocation fails open on restart).
        async with self._write_tx_lock:
            await self._write_conn.execute(
                "INSERT OR REPLACE INTO session_tokens ("
                " session_id, token_id, kind, token_hash,"
                " created_at, expires_at, revoked_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?)",
                (sid, t.token_id, t.kind, t.token_hash,
                 t.created_at_ms, t.expires_at_ms, t.revoked_at_ms),
            )

    async def revoke_token(self, sid: str, token_id: str, revoked_at_ms: int) -> None:
        assert self._write_conn is not None
        async with self._write_tx_lock:
            await self._write_conn.execute(
                "UPDATE session_tokens SET revoked_at = ?"
                " WHERE session_id = ? AND token_id = ?",
                (revoked_at_ms, sid, token_id),
            )

    async def expire_tokens(
        self, sid: str, token_ids: Sequence[str], expires_at_ms: int
    ) -> None:
        """Set ``expires_at`` of the given tokens (join-token invalidation)."""
        assert self._write_conn is not None
        if not token_ids:
            return
        async with self._write_tx_lock:
            await self._write_conn.executemany(
                "UPDATE session_tokens SET expires_at = ?"
                " WHERE session_id = ? AND token_id = ?",
                [(expires_at_ms, sid, tid) for tid in token_ids],
            )

    async def load_tokens(self, sid: str) -> list[IssuedToken]:
        """Load a session's tokens, pruning expired join tokens first."""
        assert self._write_conn is not None
        if not self._read_pool:
            return []
        async with self._write_tx_lock:
            await self._write_conn.execute(
                "DELETE FROM session_tokens"
                " WHERE session_id = ? AND kind = 'join' AND expires_at < ?",
                (sid, int(time.time() * 1000)),
            )
        tokens: list[IssuedToken] = []
        async with self._read_pool[0].execute(
            "SELECT token_id, kind, token_hash, created_at, expires_at, revoked_at"
            " FROM session_tokens WHERE session_id = ? ORDER BY created_at, token_id",
            (sid,),
        ) as cur:
            async for tid, kind, thash, created, expires, revoked in cur:
                tokens.append(IssuedToken(
                    token_id=tid, kind=kind, token_hash=bytes(thash),
                    created_at_ms=created, expires_at_ms=expires,
                    revoked_at_ms=revoked,
                ))
        return tokens

    async def load_auth(self, sid: str) -> SessionAuth | None:
        """Rebuild a session's credential registry from disk (cold/ended sessions)."""
        import json as _json
        if not self._read_pool:
            return None
        conn = self._read_pool[0]
        async with conn.execute(
            "SELECT creator_token_hash, owner_account_id FROM sessions"
            " WHERE session_id = ?", (sid,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        auth = SessionAuth(bytes(row[0]), row[1])
        auth.restore(await self.load_tokens(sid))
        async with conn.execute(
            "SELECT participant_id, snapshot_json FROM participants"
            " WHERE session_id = ? AND left_at IS NULL",
            (sid,),
        ) as cur:
            async for pid, snap_json in cur:
                token_hex = _json.loads(snap_json).get("token_hash")
                if token_hex:
                    auth.register_participant(pid, bytes.fromhex(token_hex))
        return auth

    # ----- sweep helpers -----

    async def find_expired_sessions(self, *, now_ms: int, safety_seconds: int,
                                     batch: int = 1000) -> list[str]:
        if not self._read_pool:
            return []
        sids: list[str] = []
        async with self._read_pool[0].execute(
            "SELECT session_id FROM sessions"
            " WHERE ended_at IS NULL AND suspended = 0 AND ("
            "  (persistence_mode = 'ttl'"
            "   AND last_activity_at + persistence_ttl_seconds * 1000 < ?)"
            "  OR (persistence_mode = 'until_deleted'"
            "   AND last_activity_at + ? * 1000 < ?)"
            " ) LIMIT ?",
            (now_ms, safety_seconds, now_ms, batch),
        ) as cur:
            async for (sid,) in cur:
                sids.append(sid)
        return sids

    async def find_stranded(self, *, now_ms: int, idle_threshold_hours: int = 24,
                             batch: int = 1000) -> list[str]:
        if not self._read_pool:
            return []
        threshold_ms = idle_threshold_hours * 3600 * 1000
        sids: list[str] = []
        async with self._read_pool[0].execute(
            "SELECT session_id FROM sessions"
            " WHERE ended_at IS NULL AND suspended = 0 AND last_activity_at < ? LIMIT ?",
            (now_ms - threshold_ms, batch),
        ) as cur:
            async for (sid,) in cur:
                sids.append(sid)
        return sids
