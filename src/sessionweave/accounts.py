"""Broker accounts and their API tokens.

An account's token authorises session creation. Plaintext tokens are
returned once, at mint time; only SHA-256 digests are stored. A token is
usable only while it is not revoked, not expired, and its account is
``active``. Times are integer milliseconds.
"""

from __future__ import annotations

import ipaddress
import json
import secrets
import sqlite3
import time
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from sessionweave.access import hash_token
from sessionweave.account_events import EventLog, Origin
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.persistence import PersistenceStore, write_tx

ACCOUNT_STATUSES: frozenset[str] = frozenset({"pending", "active", "disabled"})
TOKEN_PREFIX = "swa_"
LABEL_MAX_LEN = 64

def session_creation_mode(env: Mapping[str, str]) -> Literal["open", "account"]:
    """Deployment mode from ``SW_SESSION_CREATION`` (default ``open``).

    ``account`` needs a persistence DB (accounts live there) and an admin token
    (the only way to mint accounts), so both are validated up front.
    """
    raw = (env.get("SW_SESSION_CREATION") or "open").strip().lower()
    if raw == "open":
        return "open"
    if raw != "account":
        raise ToolError(
            ErrorCode.INVALID_CONFIG,
            f"SW_SESSION_CREATION={raw!r} must be 'open' or 'account'",
        )
    if not env.get("SW_PERSISTENCE_DB_PATH"):
        raise ToolError(
            ErrorCode.INVALID_CONFIG,
            "SW_SESSION_CREATION=account requires SW_PERSISTENCE_DB_PATH",
        )
    if not env.get("SW_ADMIN_TOKEN"):
        raise ToolError(
            ErrorCode.INVALID_CONFIG,
            "SW_SESSION_CREATION=account requires SW_ADMIN_TOKEN",
        )
    return "account"


_ACCOUNT_COLS = "account_id, name, status, contact, created_by, created_at"
_TOKEN_COLS = (
    "token_id, account_id, label, created_at, expires_at, revoked_at,"
    " network_policy, approved_networks, last_used_at, last_used_ip, remote_owner,"
    " minted_by"
)
# The token (account, id) when it is usable at a time, and the account's tokens
# neither revoked nor expired at a time, one id left out.
_USABLE_TOKEN_SQL = (
    "SELECT 1 FROM account_tokens t JOIN accounts a USING (account_id)"
    " WHERE t.account_id = ? AND t.token_id = ? AND t.revoked_at IS NULL"
    " AND (t.expires_at IS NULL OR t.expires_at > ?) AND a.status = 'active'"
)
_ACTIVE_COUNT_SQL = (
    "SELECT COUNT(*) FROM account_tokens WHERE account_id = ? AND revoked_at IS NULL"
    " AND (expires_at IS NULL OR expires_at > ?) AND token_id != ?"
)
# The ids (token_id, account_id) of a token and of everything made with it.
_TREE_SQL = (
    "WITH RECURSIVE tree(id) AS (SELECT ? UNION SELECT t.token_id FROM account_tokens t"
    " JOIN tree ON t.minted_by = tree.id WHERE t.account_id = ?)"
)
NETWORK_POLICIES: frozenset[str] = frozenset({"any", "first_use", "approved_only"})
APPROVAL_TTL_MS = 24 * 3_600_000
MAX_PENDING_PER_TOKEN = 10
REJECTED_EVENT_INTERVAL_MS = 10 * 60_000
LAST_USED_INTERVAL_MS = 60_000
APPROVALS_PRUNE_INTERVAL_MS = 60_000


class ApproverGoneError(Exception):
    """The token that approved a machine is no longer usable."""


@dataclass(frozen=True)
class Account:
    account_id: str
    name: str
    status: str
    contact: str | None
    created_by: str
    created_at: int

    def to_public(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "name": self.name,
            "status": self.status,
            "contact": self.contact,
            "created_by": self.created_by,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class AccountToken:
    token_id: str
    account_id: str
    label: str
    created_at: int
    expires_at: int | None
    revoked_at: int | None
    network_policy: str = "any"
    approved_networks: tuple[str, ...] = ()
    last_used_at: int | None = None
    last_used_ip: str | None = None
    # May answer a remote session's permission prompts (the Cockpit's token).
    remote_owner: bool = False
    # The ordinary token that made this one: revoking it revokes this one too.
    minted_by: str | None = None

    @classmethod
    def from_row(cls, row: Any) -> AccountToken:
        return cls(
            row[0], row[1], row[2], row[3], row[4], row[5],
            row[6], tuple(json.loads(row[7])), row[8], row[9], bool(row[10]), row[11],
        )

    def to_public(self) -> dict[str, Any]:
        return {
            "network_policy": self.network_policy,
            "approved_networks": list(self.approved_networks),
            "last_used_at": self.last_used_at,
            "last_used_ip": self.last_used_ip,
            "remote_owner": self.remote_owner,
            "minted_by": self.minted_by,
            "token_id": self.token_id,
            "account_id": self.account_id,
            "label": self.label,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "revoked_at": self.revoked_at,
        }


@dataclass
class AuthResult:
    account: Account | None
    token_id: str | None
    refusal: Literal["network"] | None = None
    approval_id: str | None = None
    token_label: str | None = None
    account_id: str | None = None
    # When the token expires (ms since the epoch), if it does.
    expires_at: int | None = None
    # The network (CIDR) this very authentication bound a fresh first_use
    # token to, else None.
    first_use_bound: str | None = None
    # The calling token has the remote-owner capability.
    remote_owner: bool = False


def parse_ip(raw: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    ip = ipaddress.ip_address(raw.strip())
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def _normalize_cidr(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ToolError(ErrorCode.INVALID_REQUEST, "networks must be strings")
    try:
        net = ipaddress.ip_network(raw.strip(), strict=False)
    except ValueError as exc:
        raise ToolError(ErrorCode.INVALID_REQUEST, f"invalid network: {raw!r}") from exc
    if (
        isinstance(net, ipaddress.IPv6Network)
        and net.prefixlen >= 96
        and net.network_address.ipv4_mapped is not None
    ):
        # ::ffff:a.b.c.d/N is the IPv4 network a.b.c.d/(N-96): parse_ip maps
        # client addresses the same way, so store the IPv4 form.
        net = ipaddress.IPv4Network(
            (net.network_address.ipv4_mapped, net.prefixlen - 96), strict=False
        )
    return str(net)


def _normalize_networks(raw: Any) -> list[str]:
    if not isinstance(raw, (list, tuple)):
        raise ToolError(ErrorCode.INVALID_REQUEST, "approved_networks must be a list")
    out: list[str] = []
    for item in raw:
        cidr = _normalize_cidr(item)
        if cidr not in out:
            out.append(cidr)
    return out


def address_key(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> str:
    """What counts as one address (IPv4) or one /64 (IPv6): pending approvals and
    open device logins are limited per such key."""
    if isinstance(ip, ipaddress.IPv6Address):
        return str(ipaddress.ip_network(f"{ip}/64", strict=False))
    return str(ip)


def _check_policy(policy: str) -> None:
    if policy not in NETWORK_POLICIES:
        raise ToolError(ErrorCode.INVALID_REQUEST, f"invalid network policy: {policy!r}")


def _ip_in(ip: ipaddress.IPv4Address | ipaddress.IPv6Address, cidrs: list[str]) -> bool:
    for c in cidrs:
        net = ipaddress.ip_network(c, strict=False)
        if net.version == ip.version and ip in net:
            return True
    return False


def _host_cidr(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> str:
    return f"{ip}/{ip.max_prefixlen}"


def _approval_not_found(approval_id: str) -> ToolError:
    # Never echo the submitted id: a secret pasted by mistake would land in logs.
    return ToolError(ErrorCode.APPROVAL_NOT_FOUND, "unknown approval id")


def _looks_like(name: str) -> str:
    """``name`` as a person reads it: two names that are equal here can be taken
    for one another."""
    plain = unicodedata.normalize("NFKC", name).casefold()
    visible = "".join(c for c in plain if unicodedata.category(c) != "Cf")
    # Again: what an invisible character kept apart now composes.
    return " ".join(unicodedata.normalize("NFKC", visible).split())


def _name_taken(name: str) -> ToolError:
    return ToolError(ErrorCode.ACCOUNT_NAME_TAKEN, f"account name already in use: {name}")


def _not_found(account_id: str) -> ToolError:
    return ToolError(ErrorCode.ACCOUNT_NOT_FOUND, "unknown account id")


def _check_status(status: str) -> None:
    if status not in ACCOUNT_STATUSES:
        raise ToolError(ErrorCode.INVALID_REQUEST, f"invalid account status: {status!r}")


class AccountStore:
    def __init__(self, store: PersistenceStore, events: EventLog | None = None) -> None:
        self._store = store
        self.events = events
        self._rejected: dict[tuple[str, str], int] = {}
        self._last_used: dict[str, int] = {}
        self._approvals_pruned_at = 0

    async def _emit(self, account_id: str, kind: str, data: dict[str, Any]) -> None:
        if self.events is not None:
            await self.events.emit(account_id, kind, data)

    # ----- accounts -----

    async def create(
        self,
        name: str,
        *,
        status: str = "active",
        contact: str | None = None,
        created_by: str = "admin",
        distinct: bool = False,
    ) -> Account:
        """A new account. With ``distinct``, its name may not even look like
        another's (``account_name_taken``)."""
        _check_status(status)
        acc = Account(
            account_id="acc_" + secrets.token_hex(8),
            name=name,
            status=status,
            contact=contact,
            created_by=created_by,
            created_at=int(time.time() * 1000),
        )
        conn = self._write_conn()
        async with self._store._write_tx_lock:
            # Under the lock: of two look-alikes created together, one sees the other.
            # On the write connection: a read connection may still see the past.
            if distinct:
                form = _looks_like(name)
                async with conn.execute("SELECT name FROM accounts") as cur:
                    if any([_looks_like(other) == form async for (other,) in cur]):
                        raise _name_taken(name)
            try:
                await conn.execute(
                    f"INSERT INTO accounts ({_ACCOUNT_COLS}) VALUES (?, ?, ?, ?, ?, ?)",
                    (acc.account_id, acc.name, acc.status, acc.contact,
                     acc.created_by, acc.created_at),
                )
            except sqlite3.IntegrityError as exc:
                raise _name_taken(name) from exc
        return acc

    async def get(self, account_id: str) -> Account:
        async with self._read().execute(
            f"SELECT {_ACCOUNT_COLS} FROM accounts WHERE account_id = ?", (account_id,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            raise _not_found(account_id)
        return Account(*row)

    async def find_by_name(self, name: str) -> Account | None:
        """The account of ``name``, without regard to case (as the column compares)."""
        async with self._read().execute(
            f"SELECT {_ACCOUNT_COLS} FROM accounts WHERE name = ?", (name,)
        ) as cur:
            row = await cur.fetchone()
        return None if row is None else Account(*row)

    async def look_alikes(self, name: str) -> list[Account]:
        """The accounts whose name reads like ``name``, the equal one included."""
        form = _looks_like(name)
        # On the write connection, as in ``create``: nothing committed is missed.
        async with self._store._write_tx_lock:
            async with self._write_conn().execute(
                f"SELECT {_ACCOUNT_COLS} FROM accounts ORDER BY created_at, account_id"
            ) as cur:
                return [Account(*row) async for row in cur if _looks_like(row[1]) == form]

    async def list_accounts(self) -> list[Account]:
        async with self._read().execute(
            f"SELECT {_ACCOUNT_COLS} FROM accounts ORDER BY created_at, account_id"
        ) as cur:
            return [Account(*row) async for row in cur]

    async def update(
        self,
        account_id: str,
        *,
        status: str | None = None,
        name: str | None = None,
        contact: str | None = None,
    ) -> tuple[Account, Account]:
        """Apply the given changes; return (before, after)."""
        if status is not None:
            _check_status(status)
        before = await self.get(account_id)
        sets: list[str] = []
        params: list[Any] = []
        for column, value in (("status", status), ("name", name), ("contact", contact)):
            if value is not None:
                sets.append(f"{column} = ?")
                params.append(value)
        if not sets:
            return before, before
        conn = self._write_conn()
        async with self._store._write_tx_lock:
            try:
                cur = await conn.execute(
                    f"UPDATE accounts SET {', '.join(sets)} WHERE account_id = ?",
                    (*params, account_id),
                )
            except sqlite3.IntegrityError as exc:
                raise _name_taken(name or "") from exc
            if cur.rowcount == 0:
                raise _not_found(account_id)
        return before, await self.get(account_id)

    async def delete(self, account_id: str) -> None:
        """Delete an account; its tokens go with it (ON DELETE CASCADE), and
        its machines, deployed agent definitions and compositions (with their
        audit) are deleted too."""
        conn = self._write_conn()
        async with self._store._write_tx_lock:
            async with write_tx(conn):
                await conn.execute(
                    "DELETE FROM composition_changes WHERE composition_id IN"
                    " (SELECT composition_id FROM compositions WHERE owner = ?)",
                    (account_id,),
                )
                await conn.execute("DELETE FROM compositions WHERE owner = ?", (account_id,))
                for table in (
                    "agent_definitions", "agent_definition_revisions",
                    "launcher_machines", "accounts",
                ):
                    await conn.execute(
                        f"DELETE FROM {table} WHERE account_id = ?", (account_id,)
                    )

    # ----- tokens -----

    async def create_token(
        self,
        account_id: str,
        label: str,
        *,
        expires_at_ms: int | None = None,
        max_tokens: int | None = None,
        network_policy: str = "any",
        approved_networks: list[str] | None = None,
        replacing: str | None = None,
        remote_owner: bool = False,
        approved_by: str | None = None,
        token_id: str | None = None,
        minted_by: str | None = None,
        require_active: bool = False,
    ) -> tuple[str, AccountToken]:
        """Mint a token; the plaintext is returned here and never stored.

        With ``max_tokens``, refuses (``account_token_limit``) when the account
        already has that many tokens that are neither revoked nor expired. The
        token ``replacing`` (revoked by the caller right after) is not counted,
        so an account at its limit can still replace a token.

        ``approved_by`` names a token of the account that must still be usable
        when the new one is written (else :class:`ApproverGoneError`): a revocation
        that got there first wins. ``token_id`` lets the caller know the new
        token's id before it is written. ``minted_by`` is stored: revoking that
        token revokes this one (give it as ``approved_by`` too, so it cannot be
        revoked while this one is written). With ``require_active`` the account
        must be active when the token is written (``account_not_active``).
        """
        if not 1 <= len(label.strip()) <= LABEL_MAX_LEN or len(label) > LABEL_MAX_LEN:
            raise ToolError(
                ErrorCode.INVALID_REQUEST,
                f"token label must be 1-{LABEL_MAX_LEN} characters",
            )
        _check_policy(network_policy)
        networks = _normalize_networks(
            approved_networks if approved_networks is not None else []
        )
        await self.get(account_id)
        plaintext = TOKEN_PREFIX + secrets.token_urlsafe(32)
        meta = AccountToken(
            token_id=token_id or secrets.token_hex(8),
            account_id=account_id,
            label=label,
            created_at=int(time.time() * 1000),
            expires_at=expires_at_ms,
            revoked_at=None,
            network_policy=network_policy,
            approved_networks=tuple(networks),
            remote_owner=remote_owner,
            minted_by=minted_by,
        )
        conn = self._write_conn()
        # One statement, atomic by itself and with no transaction: other writers
        # use this connection without the lock, and a rollback would undo theirs.
        async with self._store._write_tx_lock:
            try:
                cur = await conn.execute(
                    "INSERT INTO account_tokens (token_id, account_id, token_hash,"
                    " label, created_at, expires_at, revoked_at, network_policy,"
                    " approved_networks, remote_owner, minted_by)"
                    " SELECT ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?"
                    f" WHERE (? IS NULL OR EXISTS ({_USABLE_TOKEN_SQL}))"
                    f" AND (? IS NULL OR ({_ACTIVE_COUNT_SQL}) < ?)"
                    " AND (? = 0 OR EXISTS (SELECT 1 FROM accounts"
                    " WHERE account_id = ? AND status = 'active'))",
                    (meta.token_id, account_id, hash_token(plaintext), label,
                     meta.created_at, expires_at_ms, network_policy,
                     json.dumps(networks), int(remote_owner), minted_by,
                     approved_by, account_id, approved_by, meta.created_at,
                     max_tokens, account_id, meta.created_at, replacing or "", max_tokens,
                     int(require_active), account_id),
                )
            except sqlite3.IntegrityError as exc:  # account deleted concurrently
                raise _not_found(account_id) from exc
            inserted = cur.rowcount
            await cur.close()
            if not inserted:
                raise await self._why_not_created(
                    account_id, meta.created_at, max_tokens, replacing, approved_by,
                    require_active)
        return plaintext, meta

    async def _why_not_created(
        self, account_id: str, now_ms: int, max_tokens: int | None,
        replacing: str | None, approved_by: str | None, require_active: bool,
    ) -> Exception:
        """Why ``create_token`` wrote nothing (the approving token first). Should
        the reason be gone by now, the limit, else the approver, is still named."""
        conn = self._write_conn()
        if approved_by is not None:
            async with conn.execute(
                _USABLE_TOKEN_SQL, (account_id, approved_by, now_ms)
            ) as cur:
                if await cur.fetchone() is None:
                    return ApproverGoneError()
        if require_active and (await self.get(account_id)).status != "active":
            return ToolError(ErrorCode.ACCOUNT_NOT_ACTIVE, "the account is not active")
        if max_tokens is None:
            return ApproverGoneError()
        async with conn.execute(
            _ACTIVE_COUNT_SQL, (account_id, now_ms, replacing or "")
        ) as cur:
            row = await cur.fetchone()
        assert row is not None
        return ToolError(
            ErrorCode.ACCOUNT_TOKEN_LIMIT,
            f"this account already has {row[0]} active tokens (limit "
            f"{max_tokens}); revoke one before minting another",
        )

    async def list_tokens(self, account_id: str) -> list[AccountToken]:
        async with self._read().execute(
            f"SELECT {_TOKEN_COLS} FROM account_tokens WHERE account_id = ?"
            " ORDER BY created_at, token_id",
            (account_id,),
        ) as cur:
            return [AccountToken.from_row(row) async for row in cur]

    async def revoke_token(self, account_id: str, token_id: str) -> AccountToken:
        """Revoke a token and what it made. Idempotent: a revoked token keeps its
        first revoke time."""
        return (await self.revoke_token_tree(account_id, token_id))[0]

    async def token_tree(self, account_id: str, token_id: str) -> list[str]:
        """``token_id`` and the ids of every token made with it, revoked or not."""
        async with self._read().execute(
            f"{_TREE_SQL} SELECT id FROM tree", (token_id, account_id)
        ) as cur:
            return [str(row[0]) async for row in cur]

    async def revoke_token_tree(
        self, account_id: str, token_id: str, *, keep: str | None = None
    ) -> tuple[AccountToken, list[tuple[str, str]]]:
        """Revoke a token and every token made with it, at any depth; also return
        ``(token_id, label)`` of the rows this call changed, so a caller emits
        ``token.revoked`` exactly once for each under concurrent revokes. It also
        ends what still lives under an already revoked token. ``keep`` is left
        alone: the replacement just made by the token it replaces."""
        conn = self._write_conn()
        # One statement: a token is written either before it (and found) or after
        # (and then its parent is no longer usable).
        async with self._store._write_tx_lock:
            rows = await conn.execute_fetchall(
                "UPDATE account_tokens SET revoked_at = ?"
                " WHERE account_id = ? AND revoked_at IS NULL AND token_id IS NOT ?"
                f" AND token_id IN ({_TREE_SQL} SELECT id FROM tree)"
                " RETURNING token_id, label",
                (int(time.time() * 1000), account_id, keep, token_id, account_id),
            )
        changed = [(str(row[0]), str(row[1])) for row in rows]
        return await self._get_token(account_id, token_id), changed

    async def _get_token(self, account_id: str, token_id: str) -> AccountToken:
        async with self._read().execute(
            f"SELECT {_TOKEN_COLS} FROM account_tokens"
            " WHERE account_id = ? AND token_id = ?",
            (account_id, token_id),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            # Generic: agents confuse token and token_id, and the error text is logged.
            raise ToolError(ErrorCode.TOKEN_NOT_FOUND, "unknown token id")
        return AccountToken.from_row(row)

    async def get_token(self, account_id: str, token_id: str) -> AccountToken:
        return await self._get_token(account_id, token_id)

    async def token_usable(
        self, account_id: str, token_id: str, now_ms: int, ip: str | None = None
    ) -> bool:
        """Re-check a token that already authenticated: not revoked, not
        expired, its account active and, with ``ip``, its network policy still
        allows ``ip``. Read-only (no events, no approvals, no last use): for a
        connection that registers only after a slow step, so a revocation in
        between is not missed."""
        try:
            token = await self._get_token(account_id, token_id)
            account = await self.get(account_id)
        except ToolError:
            return False
        if token.revoked_at is not None or account.status != "active":
            return False
        if token.expires_at is not None and token.expires_at <= now_ms:
            return False
        return ip is None or self.network_allows(token, ip)

    @staticmethod
    def network_allows(token: AccountToken, ip: str) -> bool:
        """Whether ``ip`` may use ``token`` under its current policy and networks.

        A pure check (no approvals, no first-use binding): used to decide which
        live streams to close after a policy change.
        """
        if token.network_policy == "any":
            return True
        try:
            return _ip_in(parse_ip(ip), list(token.approved_networks))
        except ValueError:
            return False

    async def set_token_networks(
        self,
        account_id: str,
        token_id: str,
        *,
        network_policy: str | None,
        approved_networks: list[str] | None,
    ) -> AccountToken:
        """Change a token's policy and/or replace its approved networks."""
        if network_policy is not None:
            _check_policy(network_policy)
        networks = (
            _normalize_networks(approved_networks) if approved_networks is not None else None
        )
        await self._get_token(account_id, token_id)
        sets: list[str] = []
        params: list[Any] = []
        if network_policy is not None:
            sets.append("network_policy = ?")
            params.append(network_policy)
        if networks is not None:
            sets.append("approved_networks = ?")
            params.append(json.dumps(networks))
        if sets:
            async with self._store._write_tx_lock:
                await self._write_conn().execute(
                    f"UPDATE account_tokens SET {', '.join(sets)}"
                    " WHERE account_id = ? AND token_id = ?",
                    (*params, account_id, token_id),
                )
        return await self._get_token(account_id, token_id)

    async def match_token(self, token: str, now_ms: int) -> Account | None:
        """The active account owning a usable token, else None (no network check)."""
        return (await self.authenticate(token, now_ms, None)).account

    async def match_token_with_id(
        self, token: str, now_ms: int
    ) -> tuple[Account, str] | None:
        """The active account owning a usable token, with that token's id."""
        res = await self.authenticate(token, now_ms, None)
        if res.account is None or res.token_id is None:
            return None
        return res.account, res.token_id

    async def authenticate(
        self,
        token: str,
        now_ms: int,
        origin: Origin | None,
        *,
        reject_origin: Origin | None = None,
    ) -> AuthResult:
        """Resolve an account token, applying its network policy to ``origin``.

        ``origin=None`` is a trusted internal call: the network check is skipped.
        ``reject_origin`` only labels a ``token.rejected`` event of such a call.

        A revoked, expired or inactive-account token always records
        ``token.rejected`` on the token's own account, even when presented on
        another account's session; it never creates a pending approval or a
        network event.
        """
        async with self._read().execute(
            "SELECT a.account_id, a.name, a.status, a.contact, a.created_by,"
            " a.created_at, t.token_id, t.label, t.revoked_at, t.expires_at,"
            " t.network_policy, t.approved_networks, t.last_used_at, t.remote_owner"
            " FROM account_tokens t JOIN accounts a ON a.account_id = t.account_id"
            " WHERE t.token_hash = ?",
            (hash_token(token),),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return AuthResult(None, None)
        account = Account(*row[:6])
        token_id, label = row[6], row[7]
        reason: str | None = None
        if row[8] is not None:
            reason = "revoked"
        elif row[9] is not None and row[9] <= now_ms:
            reason = "expired"
        elif account.status != "active":
            reason = f"account_{account.status}"
        if reason is not None:
            await self._reject(
                account.account_id, token_id, label, reason, now_ms, origin or reject_origin
            )
            return AuthResult(None, None)
        policy, networks = row[10], json.loads(row[11])
        bound: str | None = None
        if origin is not None and policy != "any":
            checked = await self._check_network(
                account, token_id, label, policy, networks, now_ms, origin
            )
            if checked is not None and checked.refusal is not None:
                return checked
            if checked is not None:  # allowed by binding a first_use token now
                bound = checked.first_use_bound
        if origin is not None:
            await self._touch(token_id, row[12], now_ms, origin)
        return AuthResult(
            account, token_id, token_label=label, account_id=account.account_id,
            expires_at=row[9], first_use_bound=bound, remote_owner=bool(row[13]),
        )

    async def _reject(
        self,
        account_id: str,
        token_id: str,
        label: str,
        reason: str,
        now_ms: int,
        origin: Origin | None,
    ) -> None:
        key = (token_id, reason)
        last = self._rejected.get(key)
        if last is not None and now_ms - last < REJECTED_EVENT_INTERVAL_MS:
            return
        self._rejected[key] = now_ms
        await self._emit(
            account_id,
            "token.rejected",
            {
                "token_id": token_id,
                "label": label,
                "reason": reason,
                "ip": origin.ip if origin else None,
                "client": origin.client if origin else None,
            },
        )

    async def _check_network(
        self,
        account: Account,
        token_id: str,
        label: str,
        policy: str,
        networks: list[str],
        now_ms: int,
        origin: Origin,
    ) -> AuthResult | None:
        """None when the origin is allowed, else the refusal result; a result
        without ``refusal`` but with ``first_use_bound`` when this call allowed
        it by binding a fresh first_use token to the origin's network."""
        try:
            ip = parse_ip(origin.ip)
        except ValueError:
            ip = None
        if ip is not None:
            if _ip_in(ip, networks):
                return None
            if policy == "first_use" and not networks:
                bound: str | None = None
                async with self._store._write_tx_lock:
                    async with self._write_conn().execute(
                        "SELECT approved_networks, network_policy FROM account_tokens"
                        " WHERE token_id = ?",
                        (token_id,),
                    ) as cur:
                        cur_row = await cur.fetchone()
                    current = json.loads(cur_row[0]) if cur_row is not None else None
                    cur_policy = cur_row[1] if cur_row is not None else None
                    if current == [] and cur_policy == "first_use":
                        bound = _host_cidr(ip)
                        await self._write_conn().execute(
                            "UPDATE account_tokens SET approved_networks = ?"
                            " WHERE token_id = ?",
                            (json.dumps([bound]), token_id),
                        )
                    elif current is not None and _ip_in(ip, current):
                        return None
                if bound is not None:
                    await self._emit(
                        account.account_id,
                        "token.network_approved",
                        {
                            "token": {"id": token_id, "label": label},
                            "token_id": token_id,
                            "label": label,
                            "ip": str(ip),
                            "cidr": bound,
                            "by": "first_use",
                            "client": origin.client,
                        },
                    )
                    return AuthResult(None, token_id, first_use_bound=bound)
        if ip is None:
            # No usable address to approve: refuse, but record nothing.
            return AuthResult(
                None, token_id, refusal="network",
                token_label=label, account_id=account.account_id,
            )
        ip_text = str(ip)
        approval_id, created = await self._pending(
            account.account_id, token_id, ip, origin.client, now_ms
        )
        if created:
            await self._emit(
                account.account_id,
                "token.network_pending",
                {
                    "token_id": token_id,
                    "label": label,
                    "approval_id": approval_id,
                    "ip": ip_text,
                    "client": origin.client,
                    "expires_at": now_ms + APPROVAL_TTL_MS,
                },
            )
        return AuthResult(
            None, token_id, refusal="network", approval_id=approval_id,
            token_label=label, account_id=account.account_id,
        )

    async def _find_pending(
        self, conn: Any, token_id: str, key: str, now_ms: int
    ) -> str | None:
        async with conn.execute(
            "SELECT approval_id, ip FROM network_approvals"
            " WHERE token_id = ? AND expires_at > ? ORDER BY created_at, rowid",
            (token_id, now_ms),
        ) as cur:
            for approval_id, ip_text in await cur.fetchall():
                try:
                    if address_key(parse_ip(ip_text)) == key:
                        return str(approval_id)
                except ValueError:
                    continue
        return None

    async def _pending(
        self,
        account_id: str,
        token_id: str,
        ip: ipaddress.IPv4Address | ipaddress.IPv6Address,
        client: str | None,
        now_ms: int,
    ) -> tuple[str, bool]:
        key = address_key(ip)
        # Repeats (the common case under attack) are answered from a read
        # connection: no write transaction per refused request.
        found = await self._find_pending(self._read(), token_id, key, now_ms)
        if found is not None:
            return found, False
        conn = self._write_conn()
        async with self._store._write_tx_lock:
            found = await self._find_pending(conn, token_id, key, now_ms)
            if found is not None:
                return found, False
            if now_ms - self._approvals_pruned_at >= APPROVALS_PRUNE_INTERVAL_MS:
                self._approvals_pruned_at = now_ms
                await conn.execute(
                    "DELETE FROM network_approvals WHERE expires_at <= ?", (now_ms,)
                )
            approval_id = "apr_" + secrets.token_hex(8)
            await conn.execute(
                "INSERT INTO network_approvals (approval_id, token_id, account_id, ip,"
                " client, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (approval_id, token_id, account_id, str(ip), client, now_ms,
                 now_ms + APPROVAL_TTL_MS),
            )
            await conn.execute(
                "DELETE FROM network_approvals WHERE token_id = ? AND approval_id NOT IN"
                " (SELECT approval_id FROM network_approvals WHERE token_id = ?"
                "  ORDER BY created_at DESC, rowid DESC LIMIT ?)",
                (token_id, token_id, MAX_PENDING_PER_TOKEN),
            )
        return approval_id, True

    async def _touch(
        self, token_id: str, db_last: int | None, now_ms: int, origin: Origin | None
    ) -> None:
        last = self._last_used.get(token_id, db_last)
        if last is not None and now_ms - last < LAST_USED_INTERVAL_MS:
            return
        self._last_used[token_id] = now_ms
        async with self._store._write_tx_lock:
            await self._write_conn().execute(
                "UPDATE account_tokens SET last_used_at = ?, last_used_ip = ?"
                " WHERE token_id = ?",
                (now_ms, origin.ip if origin else None, token_id),
            )

    # ----- approvals -----

    async def list_approvals(self, account_id: str) -> list[dict[str, Any]]:
        now_ms = int(time.time() * 1000)
        async with self._read().execute(
            "SELECT a.approval_id, a.token_id, t.label, a.ip, a.client, a.created_at,"
            " a.expires_at FROM network_approvals a JOIN account_tokens t"
            " ON t.token_id = a.token_id WHERE a.account_id = ? AND a.expires_at > ?"
            " ORDER BY a.created_at, a.approval_id",
            (account_id, now_ms),
        ) as cur:
            return [
                {
                    "approval_id": r[0],
                    "token_id": r[1],
                    "label": r[2],
                    "ip": r[3],
                    "client": r[4],
                    "created_at": r[5],
                    "expires_at": r[6],
                }
                async for r in cur
            ]

    async def _live_approval(
        self, account_id: str, approval_id: str, now_ms: int
    ) -> tuple[str, str, str]:
        """(token_id, label, ip) of a live approval; caller holds the write lock."""
        async with self._write_conn().execute(
            "SELECT a.token_id, t.label, a.ip FROM network_approvals a"
            " JOIN account_tokens t ON t.token_id = a.token_id"
            " WHERE a.approval_id = ? AND a.account_id = ? AND a.expires_at > ?",
            (approval_id, account_id, now_ms),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            raise _approval_not_found(approval_id)
        return row[0], row[1], row[2]

    async def approve(
        self,
        account_id: str,
        approval_id: str,
        scope: Literal["ip", "network"],
        *,
        by: str = "self",
        client: str | None = None,
    ) -> AccountToken:
        if scope not in ("ip", "network"):
            raise ToolError(ErrorCode.INVALID_REQUEST, f"invalid approval scope: {scope!r}")
        # Lookup and mutation share one locked section, so a concurrent
        # approve/deny of the same approval cannot both succeed.
        async with self._store._write_tx_lock:
            conn = self._write_conn()
            token_id, label, ip_text = await self._live_approval(
                account_id, approval_id, int(time.time() * 1000)
            )
            try:
                ip = parse_ip(ip_text)
            except ValueError as exc:
                raise ToolError(
                    ErrorCode.INVALID_REQUEST, "approval has an invalid address"
                ) from exc
            if scope == "ip":
                cidr = _host_cidr(ip)
            else:
                prefix = 24 if ip.version == 4 else 64
                cidr = str(ipaddress.ip_network(f"{ip}/{prefix}", strict=False))
            async with conn.execute(
                "SELECT approved_networks FROM account_tokens WHERE token_id = ?",
                (token_id,),
            ) as cur:
                trow = await cur.fetchone()
            if trow is None:
                raise _approval_not_found(approval_id)
            networks = json.loads(trow[0])
            if cidr not in networks:
                networks.append(cidr)
            await conn.execute(
                "UPDATE account_tokens SET approved_networks = ? WHERE token_id = ?",
                (json.dumps(networks), token_id),
            )
            await conn.execute(
                "DELETE FROM network_approvals WHERE approval_id = ?", (approval_id,)
            )
        await self._emit(
            account_id,
            "token.network_approved",
            {
                "token_id": token_id,
                "label": label,
                "ip": ip_text,
                "cidr": cidr,
                "by": by,
                "client": client,
            },
        )
        return await self._get_token(account_id, token_id)

    async def deny(
        self,
        account_id: str,
        approval_id: str,
        *,
        by: str = "self",
        client: str | None = None,
    ) -> None:
        async with self._store._write_tx_lock:
            token_id, label, ip_text = await self._live_approval(
                account_id, approval_id, int(time.time() * 1000)
            )
            await self._write_conn().execute(
                "DELETE FROM network_approvals WHERE approval_id = ?", (approval_id,)
            )
        await self._emit(
            account_id,
            "token.network_denied",
            {
                "token_id": token_id,
                "label": label,
                "ip": ip_text,
                "by": by,
                "client": client,
            },
        )

    # ----- connections -----

    def _write_conn(self) -> Any:
        assert self._store._write_conn is not None
        return self._store._write_conn

    def _read(self) -> Any:
        return self._store._read_pool[0]
