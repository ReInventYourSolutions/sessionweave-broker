"""Device login: a machine asks, an approver decides, the machine collects a token once.

With automatic activation, a machine on a listed network that names an account
may be approved at once. Whatever is unclear stays pending, for a person.

The requests live in memory only, so a restart forgets them. Of the device code
only the hash is kept; codes and tokens never reach a log, an event, an error
text or the database. Entries go ``pending`` -> ``approved`` -> ``collecting``
and are then removed, or ``pending`` -> ``denied``. An owner's approval lasts
only as long as the token that gave it.
"""
from __future__ import annotations

import asyncio
import ipaddress
import logging
import re
import secrets
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from sessionweave.access import AuthFailureLimiter, hash_token
from sessionweave.accounts import (
    LABEL_MAX_LEN,
    Account,
    AccountStore,
    ApproverGoneError,
    address_key,
    parse_ip,
)
from sessionweave.config import DeviceLoginSettings
from sessionweave.errors import ErrorCode, ToolError

if TYPE_CHECKING:
    from sessionweave.tools import ToolDeps

logger = logging.getLogger(__name__)

ALPHABET = "BCDFGHJKLMNPQRSTVWXZ"
CODE_LEN = 8
POLL_INTERVAL_S = 5
# Lifetime with a link to follow, and without one (someone has to be told).
LINK_LIFETIME_S = 900
CODE_LIFETIME_S = 86_400
APPROVED_LIFETIME_S = 600
DENIED_LIFETIME_S = 600
MAX_OPEN_PER_ADDRESS = 10
MAX_OPEN_PER_SITE = 50  # an IPv6 /48
MAX_APPROVED_PER_ACCOUNT = 10  # approved, not yet collected
MAX_ADDRESS_KEYS = 10_000
MAX_OPEN = 1000
CREATIONS_PER_MINUTE = 10
POLLS_PER_MINUTE = 120
AUTO_ATTEMPTS, AUTO_ATTEMPTS_WINDOW_S = 10, 600  # approved or not
WRONG_CODES, WRONG_CODES_WINDOW_S = 30, 600
ACCOUNT_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._@-]{0,63}")


@dataclass(frozen=True)
class Approver:
    """Who decides: the relay admin, or the owner's ``remote_owner`` token."""

    kind: Literal["admin", "owner"]
    account_id: str | None
    # The owner's token; the admin has none.
    token_id: str | None = None


@dataclass(eq=False)
class _Request:
    digest: bytes = field(repr=False)
    user_code: str = field(repr=False)
    label: str
    hostname: str
    os: str
    runtime: str
    account_name: str | None
    ip: str
    address: str
    site: str | None
    created_at: int
    expires_at: int
    state: Literal["pending", "approved", "collecting", "denied"] = "pending"
    account_id: str = ""
    # The token of an owner's approval, checked again at collection.
    owner_token_id: str | None = None
    # Chosen before the token is written: once it is among the account's tokens,
    # the request no longer counts as waiting.
    token_id: str | None = None

    def public(self) -> dict[str, Any]:
        return {
            "label": self.label, "hostname": self.hostname, "os": self.os,
            "runtime": self.runtime, "ip": self.ip, "account_name": self.account_name,
            "created_at": self.created_at, "expires_at": self.expires_at,
        }


def clean_text(value: Any, limit: int, field: str) -> str:
    """A requester's text: printable, single-spaced, at most ``limit`` characters."""
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ToolError(ErrorCode.INVALID_REQUEST, f"{field} must be a string")
    printable = "".join(c for c in value if c.isprintable())
    return " ".join(printable.split())[:limit].rstrip()


def _account_name(value: Any) -> str | None:
    if value is None:
        return None
    # Runs of whitespace are one space: "Bob  Smith" must not pass for another name.
    name = " ".join(value.split()) if isinstance(value, str) else ""
    if not ACCOUNT_NAME_RE.fullmatch(name):
        raise ToolError(
            ErrorCode.INVALID_REQUEST,
            "account_name must be 1-64 letters, digits, spaces or ._@- and start with a "
            "letter or a digit",
        )
    return name


def _normalise(user_code: str) -> str | None:
    plain = user_code.upper().replace(" ", "").replace("-", "")
    return plain if len(plain) == CODE_LEN and set(plain) <= set(ALPHABET) else None


def _shown(user_code: str) -> str:
    return f"{user_code[:4]}-{user_code[4:]}"


def _address(ip: str) -> str:
    try:
        return address_key(parse_ip(ip))
    except ValueError:
        return ip


def _logged(ip: str) -> str:
    """``ip`` for a log line. Behind a trusted proxy it is a header's text, so only
    a plain address is written (no zone: that may hold anything)."""
    if "%" not in ip:
        try:
            return str(parse_ip(ip))
        except ValueError:
            pass
    return "unknown"


def _site(ip: str) -> str | None:
    """The /48 of an IPv6 address, else None."""
    try:
        address = parse_ip(ip)
    except ValueError:
        return None
    if address.version != 6:
        return None
    return str(ipaddress.IPv6Network((int(address), 48), strict=False))


class DeviceLoginManager:
    def __init__(
        self, deps: ToolDeps, settings: DeviceLoginSettings, clock_ms: Callable[[], int]
    ) -> None:
        self._deps = deps
        self.settings = settings
        self.clock_ms = clock_ms
        # Oldest first (the insertion order).
        self._requests: dict[bytes, _Request] = {}
        self._by_code: dict[str, _Request] = {}
        self._collected = 0  # collections that are over
        # Collections under way: they finish even if their request is cancelled.
        self._minting: set[asyncio.Task[dict[str, Any]]] = set()

        def limiter(
            max_hits: int, window_s: float, max_keys: int | None = None
        ) -> AuthFailureLimiter:
            return AuthFailureLimiter(
                max_hits, window_s, lambda: self.clock_ms() / 1000, max_keys)

        self._creations = limiter(CREATIONS_PER_MINUTE, 60, MAX_ADDRESS_KEYS)
        self._polls = limiter(POLLS_PER_MINUTE, 60, MAX_ADDRESS_KEYS)
        self._attempts = limiter(AUTO_ATTEMPTS, AUTO_ATTEMPTS_WINDOW_S, MAX_ADDRESS_KEYS)
        self._wrong_codes = limiter(WRONG_CODES, WRONG_CODES_WINDOW_S)

    def collections(self) -> list[asyncio.Task[dict[str, Any]]]:
        """The collections under way, for the shutdown to await before the store closes."""
        return list(self._minting)

    # ----- the machine -----

    async def start(
        self, body: dict[str, Any], *, ip: str, auto_allowed: bool
    ) -> dict[str, Any]:
        self._store()
        self._purge()
        hostname = clean_text(body.get("hostname"), LABEL_MAX_LEN, "hostname")
        label = clean_text(body.get("label"), LABEL_MAX_LEN, "label") or hostname or "agent"
        os_name = clean_text(body.get("os"), 32, "os")
        runtime = clean_text(body.get("runtime"), 32, "runtime")
        login_url = self.settings.login_url
        account_name = None if login_url else _account_name(body.get("account_name"))

        address = _address(ip)
        # A refused request is over: it takes no place of its address.
        open_now = [r for r in self._requests.values() if r.state != "denied"]
        if sum(r.address == address for r in open_now) >= MAX_OPEN_PER_ADDRESS:
            raise ToolError(
                ErrorCode.DEVICE_LOGIN_LIMIT, "too many open login requests from this address")
        site = _site(ip)
        if site and sum(r.site == site for r in open_now) >= MAX_OPEN_PER_SITE:
            raise ToolError(
                ErrorCode.DEVICE_LOGIN_LIMIT, "too many open login requests from this network")
        full = len(self._requests) >= MAX_OPEN
        victim = self._victim() if full else None
        if full and victim is None:
            raise ToolError(ErrorCode.DEVICE_LOGIN_LIMIT, "too many open login requests")
        attempt = auto_allowed and account_name is not None
        if attempt and self._attempts.is_throttled("", address):
            raise ToolError(
                ErrorCode.RATE_LIMITED, "too many automatic logins from this address")
        self._charge(self._creations, address, "too many login requests from this address")
        if attempt:
            self._attempts.record_failure("", address)
        if victim is not None:
            self._remove(victim)
            logger.info("device login evicted (too many open requests): address=%s",
                        _logged(victim.ip))

        device_code = "swd_" + secrets.token_urlsafe(32)
        user_code = ""
        while not user_code or user_code in self._by_code:
            user_code = "".join(secrets.choice(ALPHABET) for _ in range(CODE_LEN))
        lifetime = LINK_LIFETIME_S if login_url else CODE_LIFETIME_S
        now = self.clock_ms()
        request = _Request(
            digest=hash_token(device_code), user_code=user_code, label=label,
            hostname=hostname, os=os_name, runtime=runtime, account_name=account_name,
            ip=ip, address=address, site=site, created_at=now, expires_at=now + lifetime * 1000,
        )
        self._requests[request.digest] = self._by_code[user_code] = request
        logger.info("device login created: address=%s", _logged(ip))
        out = {
            "device_code": device_code, "user_code": _shown(user_code),
            "verification_url": (
                f"{login_url}#code={_shown(user_code)}&broker={self._deps.broker_id}"
                if login_url else None),
            "expires_in": lifetime, "interval": POLL_INTERVAL_S, "status": "pending",
        }
        if attempt and await self._auto_approve(request):
            out.update(
                user_code=None, verification_url=None, status="approved",
                expires_in=APPROVED_LIFETIME_S)
        return out

    async def _auto_approve(self, request: _Request) -> bool:
        """Approve ``request`` if its name may have a token without a person: a
        new name gets an account; an existing active one only with ``any-name``.
        A name that only looks like an account's, or that two accounts look like,
        is never approved. On any doubt or failure the request stays pending."""
        store = self._store()
        level, name = self.settings.auto_names, request.account_name
        assert name is not None
        try:
            alike = await store.look_alikes(name)
            account: Account | None = None
            made = False
            # A person may have decided while the database answered.
            if not alike and request.state == "pending":
                try:
                    account = await store.create(name, created_by="auto", distinct=True)
                    made = True
                except ToolError as exc:
                    if exc.code is not ErrorCode.ACCOUNT_NAME_TAKEN:
                        raise
                    alike = await store.look_alikes(name)  # someone else's, just now
            if not made:
                account = await store.find_by_name(name)
                if alike != [account]:
                    if alike:
                        logger.info(
                            "device login not approved automatically: address=%s "
                            "reason=a similar account name exists", _logged(request.ip))
                    return False
            if account is None or account.status != "active":
                return False
            if not made and level != "any-name":
                return False
            await self._grant(
                store, request, account.account_id, label="", owner_token_id=None,
                by=f"auto:{level}", approver_ip=None, automatic=True)
        except ToolError as exc:
            logger.info(
                "device login not approved automatically: address=%s reason=%s",
                _logged(request.ip), exc.code.value)
            return False
        except Exception:
            logger.exception(
                "device login: automatic approval failed, the request stays pending")
            return False
        return True

    async def collect(self, device_code: str, *, ip: str) -> dict[str, Any]:
        store = self._store()
        self._purge()
        self._charge(self._polls, _address(ip), "polling too fast from this address")
        request = self._requests.get(hash_token(device_code))
        if request is None:
            return {"status": "expired"}
        if request.state == "denied":
            self._remove(request)
            return {"status": "denied"}
        if request.state != "approved":
            return {"status": "pending", "interval": POLL_INTERVAL_S}
        # Before the first await: a second poll must not mint a second token.
        request.state = "collecting"
        # Shielded: a cancelled request must not leave a token nobody was told of.
        task = asyncio.ensure_future(self._mint(store, request, ip))
        self._minting.add(task)
        task.add_done_callback(self._minted)
        return await asyncio.shield(task)

    async def _mint(self, store: AccountStore, request: _Request, ip: str) -> dict[str, Any]:
        """Create the token of a ``collecting`` request and record it."""
        try:
            account = await store.get(request.account_id)
            if account.status != "active":
                raise _not_active()
            request.token_id = secrets.token_hex(8)
            token, meta = await store.create_token(
                account.account_id, request.label, max_tokens=self._deps.account_max_tokens,
                approved_by=request.owner_token_id, token_id=request.token_id,
                require_active=True)
            await self._emit(account.account_id, "token.created", {
                "token": {"id": meta.token_id, "label": meta.label}, "by": "device_login",
                "ip": ip, "hostname": request.hostname,
            })
        except ApproverGoneError:
            _log_orphaned(request)
            return {"status": "expired"}
        except ToolError:
            raise
        except Exception as exc:
            logger.exception("device login: could not create the token")
            raise ToolError(
                ErrorCode.DEVICE_LOGIN_FAILED,
                "the broker could not create the token; start the login again") from exc
        finally:
            # Handed over or failed, the request is over.
            self._remove(request)
            self._collected += 1
        return {
            "status": "approved", "token": token, "token_id": meta.token_id,
            "account_id": account.account_id, "account_name": account.name,
            "label": meta.label,
        }

    def _minted(self, task: asyncio.Task[dict[str, Any]]) -> None:
        self._minting.discard(task)
        if not task.cancelled():
            task.exception()  # the caller reports it, if it is still there

    # ----- the approver -----

    def lookup(self, user_code: str, approver: Approver) -> dict[str, Any]:
        self._store()
        self._purge()
        return self._find(user_code, approver).public()

    async def approve(
        self, user_code: str, approver: Approver, *, account_id: str | None,
        label: str | None, ip: str,
    ) -> dict[str, Any]:
        store = self._store()
        self._purge()
        if approver.kind == "owner":
            if account_id is not None and account_id != approver.account_id:
                raise ToolError(
                    ErrorCode.PERMISSION_FORBIDDEN,
                    "a machine can be approved for your own account only")
            account_id = approver.account_id
        if not account_id:
            raise ToolError(
                ErrorCode.INVALID_REQUEST, "account_id is required with the admin token")
        if label is not None and len(label.strip()) > LABEL_MAX_LEN:
            raise ToolError(
                ErrorCode.INVALID_REQUEST, f"label must be at most {LABEL_MAX_LEN} characters")
        chosen = clean_text(label, LABEL_MAX_LEN, "label")

        request = self._find(user_code, approver)
        account = await store.get(account_id)
        if account.status != "active":
            raise _not_active()
        owner_token_id = None
        if approver.kind == "owner":
            owner_token_id = approver.token_id or ""  # none: never usable
        await self._grant(
            store, request, account_id, label=chosen, owner_token_id=owner_token_id,
            by="admin" if approver.kind == "admin" else "self", approver_ip=ip)
        return {
            "status": "approved", "account_id": account_id,
            "account_name": account.name, "label": request.label,
        }

    async def _grant(
        self, store: AccountStore, request: _Request, account_id: str, *, label: str,
        owner_token_id: str | None, by: str, approver_ip: str | None,
        automatic: bool = False,
    ) -> None:
        """Turn a pending request into an approved one of an active account, if
        it still is pending and the account has room; record it."""
        await self._drop_orphaned(store, account_id)
        active = await self._active_tokens(store, account_id)

        # It may have been decided, or have expired, while the database answered.
        self._purge()
        if self._by_code.get(request.user_code) is not request:
            raise _not_found()
        if request.state != "pending":
            raise _decided()
        # Counted with no await before the change: concurrent approvals see each other.
        waiting = sum(
            r.account_id == account_id and r.state in ("approved", "collecting")
            and r.token_id not in active
            for r in self._requests.values()
        )
        if waiting >= MAX_APPROVED_PER_ACCOUNT:
            raise ToolError(
                ErrorCode.ACCOUNT_TOKEN_LIMIT,
                f"this account already has {waiting} approved machines that have not "
                "collected their token")
        limit = self._deps.account_max_tokens
        if len(active) + waiting >= limit:
            raise ToolError(
                ErrorCode.ACCOUNT_TOKEN_LIMIT,
                f"this account already has {len(active)} active tokens and {waiting} approved "
                f"machines (limit {limit}); revoke one before approving a machine")
        request.state = "approved"
        request.account_id = account_id
        request.owner_token_id = owner_token_id
        request.label = label or request.label
        # An approval gives at least this long; an automatic one exactly this long,
        # as the machine that asked is waiting for it.
        until = self.clock_ms() + APPROVED_LIFETIME_S * 1000
        request.expires_at = until if automatic else max(request.expires_at, until)
        await self._emit(account_id, "device_login.approved", {
            "label": request.label, "hostname": request.hostname, "ip": request.ip,
            "by": by, "approver_ip": approver_ip,
        })

    def deny(self, user_code: str, approver: Approver) -> dict[str, Any]:
        self._store()
        self._purge()
        request = self._find(user_code, approver)
        request.state = "denied"
        request.expires_at = min(
            request.expires_at, self.clock_ms() + DENIED_LIFETIME_S * 1000)
        logger.info("device login denied: address=%s", _logged(request.ip))
        return {"status": "denied"}

    def list_pending(self) -> list[dict[str, Any]]:
        self._store()
        self._purge()
        return [
            {"user_code": _shown(r.user_code), **r.public()}
            for r in self._requests.values() if r.state == "pending"
        ]

    # ----- internals -----

    async def _active_tokens(self, store: AccountStore, account_id: str) -> set[str]:
        """The ids of the account's active tokens, read again if a collection
        ended meanwhile: its token would be missed both here and as waiting."""
        while True:
            collected = self._collected
            now_real = int(time.time() * 1000)  # token times are wall clock
            active = {
                t.token_id for t in await store.list_tokens(account_id)
                if t.revoked_at is None and (t.expires_at is None or t.expires_at > now_real)
            }
            if self._collected == collected:
                return active

    async def _drop_orphaned(self, store: AccountStore, account_id: str) -> None:
        """Forget the approvals of the account whose approving token ended: their
        machines get ``expired``, and they take no place."""
        now_real = int(time.time() * 1000)
        for request in [
            r for r in self._requests.values()
            if r.account_id == account_id and r.state == "approved"
            and r.owner_token_id is not None
        ]:
            assert request.owner_token_id is not None
            usable = await store.token_usable(account_id, request.owner_token_id, now_real)
            # Not one that started collecting meanwhile: it checks for itself.
            if not usable and request.state == "approved":
                self._remove(request)
                _log_orphaned(request)

    def _store(self) -> AccountStore:
        if self._deps.accounts is None:
            raise ToolError(
                ErrorCode.ACCOUNTS_UNAVAILABLE, "accounts are not enabled on this relay")
        return self._deps.accounts

    async def _emit(self, account_id: str, kind: str, data: dict[str, Any]) -> None:
        from sessionweave.tools import emit_account_event  # tools builds this manager

        await emit_account_event(self._deps, account_id, kind, data)

    def _find(self, user_code: str, approver: Approver) -> _Request:
        """The pending request of ``user_code``. An account's wrong codes are
        limited (never by address); over the limit, right ones are refused too."""
        account = approver.account_id if approver.kind == "owner" else None
        if account is not None and self._wrong_codes.is_throttled("", account):
            raise ToolError(ErrorCode.RATE_LIMITED, "too many wrong codes; try again later")
        code = _normalise(user_code)
        request = self._by_code.get(code) if code else None
        if request is None:
            if account is not None:
                self._wrong_codes.record_failure("", account)
            raise _not_found()
        if request.state != "pending":
            raise _decided()
        return request

    def _charge(self, limiter: AuthFailureLimiter, key: str, message: str) -> None:
        if limiter.is_throttled("", key):
            raise ToolError(ErrorCode.RATE_LIMITED, message)
        limiter.record_failure("", key)

    def _remove(self, request: _Request) -> None:
        if self._requests.get(request.digest) is request:
            del self._requests[request.digest]
            del self._by_code[request.user_code]

    def _purge(self) -> None:
        now = self.clock_ms()
        for request in [r for r in self._requests.values()
                        if now >= r.expires_at and r.state != "collecting"]:
            self._remove(request)
            if request.state == "pending":
                logger.info("device login expired: address=%s", _logged(request.ip))

    def _victim(self) -> _Request | None:
        """The oldest denied request; else the oldest pending one of the address
        with the most open ones (tie: the address whose oldest request is oldest)."""
        requests = self._requests.values()
        denied = next((r for r in requests if r.state == "denied"), None)
        if denied is not None:
            return denied
        open_of = Counter(r.address for r in requests)
        # A Counter keeps first-seen order and max() the first of equals.
        waiting = {r.address for r in requests if r.state == "pending"}
        if not waiting:
            return None
        address = max((a for a in open_of if a in waiting), key=open_of.__getitem__)
        return next(r for r in requests if r.address == address and r.state == "pending")


def _log_orphaned(request: _Request) -> None:
    logger.info(
        "device login dropped (the approving token is no longer valid): address=%s",
        _logged(request.ip))


def _not_found() -> ToolError:
    return ToolError(
        ErrorCode.DEVICE_LOGIN_NOT_FOUND,
        "no such code: it is wrong, expired or already used")


def _decided() -> ToolError:
    return ToolError(
        ErrorCode.DEVICE_LOGIN_DECIDED, "this request was already approved or denied")


def _not_active() -> ToolError:
    return ToolError(ErrorCode.ACCOUNT_NOT_ACTIVE, "the account is not active")
