from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, fields, replace
from ipaddress import IPv4Network, IPv6Network, ip_network
from typing import Any, Literal
from urllib.parse import urlsplit

from sessionweave.errors import ErrorCode, ToolError


@dataclass(slots=True, frozen=True)
class SessionConfig:
    max_participants: int = 16
    max_payload_bytes: int = 262_144
    idle_ttl_seconds: int = 1800
    default_command_timeout_seconds: int = 60
    max_command_timeout_seconds: int = 300
    offline_grace_seconds: int = 300
    max_pending_notifications_per_participant: int = 1000
    max_wait_seconds: int = 600
    max_concurrent_waits_total: int = 1000
    max_wait_seconds_mcp: int = 20
    # Cap on agents launched into one session through launchers (0 = none).
    max_launched_agents: int = 10
    # Aggregate byte budget for all buffered notifications across all
    # participants in this session. Defeats the OOM vector where a
    # compromised participant pushes ``count_cap x payload_cap`` bytes
    # of slow-to-drain notifications. When exceeded, oldest events
    # across the session are dropped until the budget is met, and a
    # ``buffer_evicted reason=session_byte_cap`` event is emitted on
    # the firehose so observers see the back-pressure.
    max_buffer_bytes_per_session: int = 50 * 1024 * 1024  # 50 MiB
    # Persistence (sub-project #2). Default is empty = persistence disabled;
    # operator opts in by setting SW_PERSISTENCE_DB_PATH at deploy time.
    persistence_db_path: str = ""
    persistence_db_pool_size: int = 4
    persistence_sweep_interval_seconds: int = 60
    persistence_until_deleted_safety_seconds: int = 7_776_000  # 90 days


@dataclass(slots=True, frozen=True)
class ConfigBounds:
    max_participants_min: int = 2
    max_participants_max: int = 256
    max_payload_bytes_min: int = 1024
    max_payload_bytes_max: int = 4_194_304
    idle_ttl_seconds_min: int = 60
    idle_ttl_seconds_max: int = 86_400
    default_command_timeout_seconds_min: int = 1
    max_command_timeout_seconds_min: int = 1
    max_command_timeout_seconds_max: int = 3600
    offline_grace_seconds_min: int = 0
    offline_grace_seconds_max: int = 3600
    max_pending_notifications_per_participant_min: int = 0
    max_pending_notifications_per_participant_max: int = 100_000
    max_wait_seconds_min: int = 1
    max_wait_seconds_max: int = 3600
    max_concurrent_waits_total_min: int = 0
    max_concurrent_waits_total_max: int = 100_000
    max_wait_seconds_mcp_min: int = 1
    max_wait_seconds_mcp_max: int = 60
    max_launched_agents_min: int = 0
    max_launched_agents_max: int = 100
    # Bytes; lower bound forces operators to plan at least 1 MiB
    # headroom, upper bound caps a single session at 4 GiB before the
    # operator has to think about cgroup memory pressure.
    max_buffer_bytes_per_session_min: int = 1 * 1024 * 1024  # 1 MiB
    max_buffer_bytes_per_session_max: int = 4 * 1024 * 1024 * 1024  # 4 GiB
    # `persistence_ttl_seconds_{min,max}` bound `PersistenceConfig.ttl_seconds`
    # (input to session_create when persistence={"mode": "ttl", ...}), validated
    # at the tool layer (Task 13). They have no counterpart field on
    # `SessionConfig` — persistence is per-create-call, not a deployment knob.
    persistence_ttl_seconds_min: int = 3600          # 1 hour
    persistence_ttl_seconds_max: int = 7_776_000     # 90 days
    persistence_db_pool_size_min: int = 1
    persistence_db_pool_size_max: int = 32
    persistence_sweep_interval_seconds_min: int = 10
    persistence_sweep_interval_seconds_max: int = 3600

    @staticmethod
    def builtin() -> ConfigBounds:
        return ConfigBounds()


@dataclass(slots=True, frozen=True)
class DeploymentDefaults:
    defaults: SessionConfig
    bounds: ConfigBounds


_INT_FIELDS: tuple[str, ...] = tuple(f.name for f in fields(SessionConfig))


def apply_overrides(
    defaults: SessionConfig,
    bounds: ConfigBounds,
    overrides: Mapping[str, Any],
) -> SessionConfig:
    candidate: dict[str, Any] = {}
    for key, value in overrides.items():
        if key not in _INT_FIELDS:
            raise ToolError(ErrorCode.INVALID_CONFIG, f"unknown config key: {key}")
        if not isinstance(value, int) or isinstance(value, bool):
            raise ToolError(
                ErrorCode.INVALID_CONFIG, f"{key} must be int, got {type(value).__name__}"
            )
        candidate[key] = value

    merged = replace(defaults, **candidate)
    _validate(merged, bounds, overridden=set(candidate))
    return merged


def _validate(cfg: SessionConfig, b: ConfigBounds, *, overridden: set[str] | None = None) -> None:
    """Validate cfg against bounds.

    When *overridden* is provided, only fields in that set are range-checked
    against the operator bounds.  This lets deployment defaults be set outside
    the client-facing range (e.g. a very short idle_ttl for testing) while
    still enforcing bounds on client-supplied values.
    The cross-field constraint ``default_command_timeout_seconds <=
    max_command_timeout_seconds`` is enforced whenever either field is touched.
    """
    def check(field: str, value: int, lo: int, hi: int | None) -> None:
        if overridden is not None and field not in overridden:
            return
        if value < lo or (hi is not None and value > hi):
            raise ToolError(
                ErrorCode.INVALID_CONFIG,
                f"{field}={value} outside bounds [{lo}, {hi}]",
            )

    check("max_participants", cfg.max_participants, b.max_participants_min, b.max_participants_max)
    check(
        "max_launched_agents",
        cfg.max_launched_agents,
        b.max_launched_agents_min,
        b.max_launched_agents_max,
    )
    check(
        "max_payload_bytes",
        cfg.max_payload_bytes,
        b.max_payload_bytes_min,
        b.max_payload_bytes_max,
    )
    check(
        "idle_ttl_seconds",
        cfg.idle_ttl_seconds,
        b.idle_ttl_seconds_min,
        b.idle_ttl_seconds_max,
    )
    check(
        "max_command_timeout_seconds",
        cfg.max_command_timeout_seconds,
        b.max_command_timeout_seconds_min,
        b.max_command_timeout_seconds_max,
    )
    # Per-field bounds check for default_command_timeout_seconds (subject to override guard).
    check(
        "default_command_timeout_seconds",
        cfg.default_command_timeout_seconds,
        b.default_command_timeout_seconds_min,
        None,
    )
    # Cross-field invariant: enforce when either timeout field is overridden.
    if (
        overridden is None
        or "default_command_timeout_seconds" in overridden
        or "max_command_timeout_seconds" in overridden
    ):
        if cfg.default_command_timeout_seconds > cfg.max_command_timeout_seconds:
            raise ToolError(
                ErrorCode.INVALID_CONFIG,
                f"default_command_timeout_seconds={cfg.default_command_timeout_seconds} "
                f"exceeds max_command_timeout_seconds={cfg.max_command_timeout_seconds}",
            )
    # Cross-field invariant: max_wait_seconds_mcp must never exceed
    # max_wait_seconds. Otherwise the tools.py clamp would report
    # effective_timeout_seconds=max_wait_seconds_mcp while
    # Session.wait_for_event silently re-clamps to the smaller REST cap.
    if (
        overridden is None
        or "max_wait_seconds_mcp" in overridden
        or "max_wait_seconds" in overridden
    ):
        if cfg.max_wait_seconds_mcp > cfg.max_wait_seconds:
            raise ToolError(
                ErrorCode.INVALID_CONFIG,
                f"max_wait_seconds_mcp={cfg.max_wait_seconds_mcp} "
                f"exceeds max_wait_seconds={cfg.max_wait_seconds}",
            )
    check(
        "offline_grace_seconds",
        cfg.offline_grace_seconds,
        b.offline_grace_seconds_min,
        b.offline_grace_seconds_max,
    )
    check(
        "max_pending_notifications_per_participant",
        cfg.max_pending_notifications_per_participant,
        b.max_pending_notifications_per_participant_min,
        b.max_pending_notifications_per_participant_max,
    )
    check(
        "max_wait_seconds",
        cfg.max_wait_seconds,
        b.max_wait_seconds_min,
        b.max_wait_seconds_max,
    )
    check(
        "max_concurrent_waits_total",
        cfg.max_concurrent_waits_total,
        b.max_concurrent_waits_total_min,
        b.max_concurrent_waits_total_max,
    )
    check(
        "max_wait_seconds_mcp",
        cfg.max_wait_seconds_mcp,
        b.max_wait_seconds_mcp_min,
        b.max_wait_seconds_mcp_max,
    )
    check(
        "max_buffer_bytes_per_session",
        cfg.max_buffer_bytes_per_session,
        b.max_buffer_bytes_per_session_min,
        b.max_buffer_bytes_per_session_max,
    )
    check(
        "persistence_db_pool_size",
        cfg.persistence_db_pool_size,
        b.persistence_db_pool_size_min,
        b.persistence_db_pool_size_max,
    )
    check(
        "persistence_sweep_interval_seconds",
        cfg.persistence_sweep_interval_seconds,
        b.persistence_sweep_interval_seconds_min,
        b.persistence_sweep_interval_seconds_max,
    )


def load_deployment_defaults(env: Mapping[str, str]) -> DeploymentDefaults:
    def env_int(name: str, default: int) -> int:
        raw = env.get(name, str(default))
        try:
            return int(raw)
        except (TypeError, ValueError) as e:
            raise ToolError(
                ErrorCode.INVALID_CONFIG,
                f"{name}={raw!r} is not an integer: {e}",
            ) from e

    defaults = SessionConfig(
        max_participants=env_int("SW_DEFAULT_MAX_PARTICIPANTS", 16),
        max_payload_bytes=env_int("SW_DEFAULT_MAX_PAYLOAD_BYTES", 262_144),
        idle_ttl_seconds=env_int("SW_DEFAULT_IDLE_TTL_SECONDS", 1800),
        default_command_timeout_seconds=env_int("SW_DEFAULT_COMMAND_TIMEOUT_SECONDS", 60),
        max_command_timeout_seconds=env_int("SW_DEFAULT_MAX_COMMAND_TIMEOUT_SECONDS", 300),
        offline_grace_seconds=env_int("SW_DEFAULT_OFFLINE_GRACE_SECONDS", 300),
        max_pending_notifications_per_participant=env_int(
            "SW_DEFAULT_MAX_PENDING_NOTIFICATIONS", 1000
        ),
        max_wait_seconds=env_int("SW_DEFAULT_MAX_WAIT_SECONDS", 600),
        max_concurrent_waits_total=env_int("SW_DEFAULT_MAX_CONCURRENT_WAITS_TOTAL", 1000),
        max_wait_seconds_mcp=env_int("SW_DEFAULT_MAX_WAIT_SECONDS_MCP", 20),
        max_launched_agents=env_int("SW_DEFAULT_MAX_LAUNCHED_AGENTS", 10),
        max_buffer_bytes_per_session=env_int(
            "SW_DEFAULT_MAX_BUFFER_BYTES_PER_SESSION", 50 * 1024 * 1024
        ),
        persistence_db_path=env.get("SW_PERSISTENCE_DB_PATH", ""),
        persistence_db_pool_size=env_int("SW_PERSISTENCE_DB_POOL_SIZE", 4),
        persistence_sweep_interval_seconds=env_int("SW_PERSISTENCE_SWEEP_INTERVAL_SECONDS", 60),
        persistence_until_deleted_safety_seconds=env_int(
            "SW_PERSISTENCE_UNTIL_DELETED_SAFETY_SECONDS", 7_776_000
        ),
    )
    bounds = ConfigBounds(
        max_participants_min=env_int("SW_MIN_MAX_PARTICIPANTS", 2),
        max_participants_max=env_int("SW_MAX_MAX_PARTICIPANTS", 256),
        max_payload_bytes_min=env_int("SW_MIN_MAX_PAYLOAD_BYTES", 1024),
        max_payload_bytes_max=env_int("SW_MAX_MAX_PAYLOAD_BYTES", 4_194_304),
        idle_ttl_seconds_min=env_int("SW_MIN_IDLE_TTL_SECONDS", 60),
        idle_ttl_seconds_max=env_int("SW_MAX_IDLE_TTL_SECONDS", 86_400),
        default_command_timeout_seconds_min=env_int("SW_MIN_DEFAULT_COMMAND_TIMEOUT_SECONDS", 1),
        max_command_timeout_seconds_min=env_int("SW_MIN_MAX_COMMAND_TIMEOUT_SECONDS", 1),
        max_command_timeout_seconds_max=env_int("SW_MAX_MAX_COMMAND_TIMEOUT_SECONDS", 3600),
        offline_grace_seconds_min=env_int("SW_MIN_OFFLINE_GRACE_SECONDS", 0),
        offline_grace_seconds_max=env_int("SW_MAX_OFFLINE_GRACE_SECONDS", 3600),
        max_pending_notifications_per_participant_min=env_int(
            "SW_MIN_MAX_PENDING_NOTIFICATIONS", 0
        ),
        max_pending_notifications_per_participant_max=env_int(
            "SW_MAX_MAX_PENDING_NOTIFICATIONS", 100_000
        ),
        max_wait_seconds_min=env_int("SW_MIN_MAX_WAIT_SECONDS", 1),
        max_wait_seconds_max=env_int("SW_MAX_MAX_WAIT_SECONDS", 3600),
        max_concurrent_waits_total_min=env_int("SW_MIN_MAX_CONCURRENT_WAITS_TOTAL", 0),
        max_concurrent_waits_total_max=env_int("SW_MAX_MAX_CONCURRENT_WAITS_TOTAL", 100_000),
        max_wait_seconds_mcp_min=env_int("SW_MIN_MAX_WAIT_SECONDS_MCP", 1),
        max_wait_seconds_mcp_max=env_int("SW_MAX_MAX_WAIT_SECONDS_MCP", 60),
        max_launched_agents_min=env_int("SW_MIN_MAX_LAUNCHED_AGENTS", 0),
        max_launched_agents_max=env_int("SW_MAX_MAX_LAUNCHED_AGENTS", 100),
        max_buffer_bytes_per_session_min=env_int(
            "SW_MIN_MAX_BUFFER_BYTES_PER_SESSION", 1 * 1024 * 1024
        ),
        max_buffer_bytes_per_session_max=env_int(
            "SW_MAX_MAX_BUFFER_BYTES_PER_SESSION", 4 * 1024 * 1024 * 1024
        ),
        persistence_ttl_seconds_min=env_int("SW_MIN_PERSISTENCE_TTL_SECONDS", 3600),
        persistence_ttl_seconds_max=env_int("SW_MAX_PERSISTENCE_TTL_SECONDS", 7_776_000),
        persistence_db_pool_size_min=env_int("SW_MIN_PERSISTENCE_DB_POOL_SIZE", 1),
        persistence_db_pool_size_max=env_int("SW_MAX_PERSISTENCE_DB_POOL_SIZE", 32),
        persistence_sweep_interval_seconds_min=env_int(
            "SW_MIN_PERSISTENCE_SWEEP_INTERVAL_SECONDS", 10
        ),
        persistence_sweep_interval_seconds_max=env_int(
            "SW_MAX_PERSISTENCE_SWEEP_INTERVAL_SECONDS", 3600
        ),
    )
    # Operator misconfiguration: defaults must fit inside bounds at startup
    # so sessions created without client config overrides don't silently use
    # out-of-range values. _validate with overridden=None range-checks all
    # fields against the bounds.
    _validate(defaults, bounds, overridden=None)

    return DeploymentDefaults(defaults=defaults, bounds=bounds)


@dataclass(frozen=True)
class CompositionSettings:
    """Composition limits from the environment (each clamped to its range)."""

    max_active: int = 10
    retention_days: int = 30
    min_time_limit_s: int = 60
    min_grace_s: int = 30
    min_question_s: int = 60
    max_extensions: int = 3
    relaunch_wait_s: int = 20


def composition_settings(env: Mapping[str, str]) -> CompositionSettings:
    """``SW_COMPOSITION_MAX_ACTIVE`` (live compositions per owner, 1..100,
    default 10), ``SW_COMPOSITION_RETENTION_DAYS`` (days an ended composition
    is kept, 1..3650, default 30), ``SW_COMPOSITION_MIN_TIME_LIMIT_S`` (the
    smallest time limit, 1..60, default 60) and ``SW_COMPOSITION_MIN_GRACE_S``
    (the smallest grace period, 1..30, default 30), ``SW_COMPOSITION_MIN_QUESTION_S``
    (the shortest question deadline, 1..60, default 60) and
    ``SW_COMPOSITION_MAX_EXTENSIONS`` (time-limit extensions the coordinator may
    make, 0..20, default 3) and ``SW_COMPOSITION_RELAUNCH_WAIT_S`` (how long a
    member restart/replace waits for the old agent to stop on its machine, and
    for the new launch's first answer, 1..120, default 20). The minimums exist
    for tests and demos. Invalid
    values fall back to the default."""

    def read(name: str, default: int, lo: int, hi: int) -> int:
        raw = env.get(name, "").strip()
        try:
            value = int(raw) if raw else default
        except ValueError:
            value = default
        return min(max(value, lo), hi)

    return CompositionSettings(
        max_active=read("SW_COMPOSITION_MAX_ACTIVE", 10, 1, 100),
        retention_days=read("SW_COMPOSITION_RETENTION_DAYS", 30, 1, 3650),
        min_time_limit_s=read("SW_COMPOSITION_MIN_TIME_LIMIT_S", 60, 1, 60),
        min_grace_s=read("SW_COMPOSITION_MIN_GRACE_S", 30, 1, 30),
        min_question_s=read("SW_COMPOSITION_MIN_QUESTION_S", 60, 1, 60),
        max_extensions=read("SW_COMPOSITION_MAX_EXTENSIONS", 3, 0, 20),
        relaunch_wait_s=read("SW_COMPOSITION_RELAUNCH_WAIT_S", 20, 1, 120),
    )


@dataclass(frozen=True)
class ApprovalSettings:
    """Approval limits from the environment (each clamped to its range)."""

    timeout_s: int = 1800
    pending_max: int = 5


def approval_settings(env: Mapping[str, str]) -> ApprovalSettings:
    """``SW_APPROVAL_TIMEOUT_S`` (seconds a request waits for a decision before it
    expires, never approved, 5..86400, default 1800) and ``SW_APPROVAL_PENDING_MAX``
    (pending requests per launched agent, 1..50, default 5). Invalid values fall
    back to the default."""

    def read(name: str, default: int, lo: int, hi: int) -> int:
        raw = env.get(name, "").strip()
        try:
            value = int(raw) if raw else default
        except ValueError:
            value = default
        return min(max(value, lo), hi)

    return ApprovalSettings(
        timeout_s=read("SW_APPROVAL_TIMEOUT_S", 1800, 5, 86400),
        pending_max=read("SW_APPROVAL_PENDING_MAX", 5, 1, 50),
    )


@dataclass(frozen=True)
class RemoteSessionSettings:
    """Remote-session liveness from the environment (clamped to its range)."""

    offline_grace_s: int = 120
    # Seconds a relayed permission prompt stays answerable (then "expired").
    permission_ttl_s: int = 600
    # Seconds between liveness sweeps; 0 disables the background loop (tests).
    sweep_s: int = 5


def remote_session_settings(env: Mapping[str, str]) -> RemoteSessionSettings:
    """``SW_REMOTE_OFFLINE_GRACE_S`` (seconds a remote session's plugin may stay
    disconnected before the remote session ends and its ID is freed, 5..3600,
    default 120) and ``SW_REMOTE_PERMISSION_TTL_S`` (seconds a relayed
    permission prompt stays answerable before it is ``expired``, 30..86400,
    default 600). Invalid values fall back to the default."""

    def read(name: str, default: int, lo: int, hi: int) -> int:
        raw = env.get(name, "").strip()
        try:
            value = int(raw) if raw else default
        except ValueError:
            value = default
        return min(max(value, lo), hi)

    return RemoteSessionSettings(
        offline_grace_s=read("SW_REMOTE_OFFLINE_GRACE_S", 120, 5, 3600),
        permission_ttl_s=read("SW_REMOTE_PERMISSION_TTL_S", 600, 30, 86400),
    )


@dataclass(frozen=True)
class DeviceLoginSettings:
    """The browser login of a machine and the automatic activation."""

    login_url: str | None = None
    auto_networks: tuple[IPv4Network | IPv6Network, ...] = ()
    auto_names: Literal["new-names", "any-name"] = "new-names"


def device_login_settings(env: Mapping[str, str]) -> DeviceLoginSettings:
    """``SW_LOGIN_URL`` (the Cockpit page where a user approves a machine),
    ``SW_AUTO_ACTIVATE_NETWORKS`` (comma-separated CIDRs whose machines need no
    administrator; empty = off) and ``SW_AUTO_ACTIVATE_NAMES`` (``new-names``,
    the default, or ``any-name``). Unlike the other settings, an invalid value
    raises: a mistyped network must not turn into a silent default. With
    automatic activation on, ``SW_FORWARDED_ALLOW_IPS`` may hold neither
    everyone nor a wide network: whoever is trusted writes any client address."""
    raw_names = env.get("SW_AUTO_ACTIVATE_NAMES", "").strip() or "new-names"
    names: Literal["new-names", "any-name"] = "new-names"
    if raw_names == "any-name":
        names = "any-name"
    elif raw_names != "new-names":
        raise ToolError(
            ErrorCode.INVALID_CONFIG, "SW_AUTO_ACTIVATE_NAMES must be new-names or any-name"
        )
    networks = _auto_networks(env.get("SW_AUTO_ACTIVATE_NETWORKS", ""))
    if networks and not env.get("SW_PERSISTENCE_DB_PATH", ""):
        raise ToolError(
            ErrorCode.INVALID_CONFIG,
            "SW_AUTO_ACTIVATE_NETWORKS needs SW_PERSISTENCE_DB_PATH",
        )
    if networks and _trusts_everyone(env.get("SW_FORWARDED_ALLOW_IPS", "")):
        raise ToolError(
            ErrorCode.INVALID_CONFIG,
            "SW_AUTO_ACTIVATE_NETWORKS cannot be used while SW_FORWARDED_ALLOW_IPS holds "
            "'*' or a /0 network: any client could then write its own address. List every "
            "proxy by its address",
        )
    if networks:
        _check_trusted_proxies(env.get("SW_FORWARDED_ALLOW_IPS", ""))
    return DeviceLoginSettings(_login_url(env.get("SW_LOGIN_URL", "").strip()), networks, names)


def _trusts_everyone(forwarded_allow_ips: str) -> bool:
    for entry in (e.strip() for e in forwarded_allow_ips.split(",")):
        if entry == "*":
            return True
        if "/" in entry:
            try:
                if ip_network(entry, strict=False).prefixlen == 0:
                    return True
            except ValueError:
                pass  # uvicorn matches it as a name, not as a network
    return False


# Where a whole range may be one's own; anywhere else only a small one may be.
_PRIVATE_NETWORKS = tuple(ip_network(n) for n in (
    "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8", "169.254.0.0/16",
    "::1/128", "fc00::/7", "fe80::/10",
))


_MAPPED = IPv6Network("::ffff:0:0/96")


def _check_trusted_proxies(forwarded_allow_ips: str) -> None:
    """Each trusted proxy may name any client, so no entry may be wider than the
    widest network one can list (public ranges: /24 and /48), and none may be of
    a form that would never match the connection's address."""

    def refuse(entry: str, why: str) -> ToolError:
        return ToolError(
            ErrorCode.INVALID_CONFIG,
            f"SW_FORWARDED_ALLOW_IPS: {entry!r} {why} (with SW_AUTO_ACTIVATE_NETWORKS set)",
        )

    for entry in (e.strip() for e in forwarded_allow_ips.split(",")):
        if "%" in entry:
            raise refuse(entry, "has a zone id: write the address without it")
        try:
            net = ip_network(entry, strict=False)
        except ValueError:
            continue  # empty, or a name: uvicorn never matches an address with it
        private = any(
            net.version == p.version and net.subnet_of(p)  # type: ignore[arg-type]
            for p in _PRIVATE_NETWORKS
        )
        v4 = net.version == 4
        floor = (8 if v4 else 7) if private else (24 if v4 else 48)
        if net.prefixlen < floor:
            raise refuse(entry, "is too wide: list every proxy by its address")
        if isinstance(net, IPv6Network) and net.overlaps(_MAPPED):
            raise refuse(entry, "is or covers IPv4-mapped addresses: write it as IPv4")


def _auto_networks(raw: str) -> tuple[IPv4Network | IPv6Network, ...]:
    networks: list[IPv4Network | IPv6Network] = []
    for entry in (e.strip() for e in raw.split(",")):
        if not entry:
            continue
        try:
            net = ip_network(entry)
        except ValueError as e:
            raise ToolError(
                ErrorCode.INVALID_CONFIG,
                f"SW_AUTO_ACTIVATE_NETWORKS: {entry!r} is not a network: {e}",
            ) from e
        # Clients are compared as IPv4: a mapped network would never match.
        if isinstance(net, IPv6Network) and net.network_address.ipv4_mapped is not None:
            raise ToolError(
                ErrorCode.INVALID_CONFIG,
                f"SW_AUTO_ACTIVATE_NETWORKS: {entry!r} is IPv4-mapped: write it as IPv4",
            )
        # Wider than any private range: a mistake, not a choice.
        if net.prefixlen < (8 if net.version == 4 else 7):
            raise ToolError(
                ErrorCode.INVALID_CONFIG, f"SW_AUTO_ACTIVATE_NETWORKS: {entry!r} is too wide"
            )
        networks.append(net)
    return tuple(networks)


# The login link the setup command accepts is ``<login_url>#code=XXXX-XXXX&broker=<id>`` in
# this shape and at most 1000 characters (43 of them follow the address). Both sides test the
# same list of cases.
_LOGIN_URL_RE = re.compile(r"https?://[A-Za-z0-9._-]+(:[0-9]+)?(/[A-Za-z0-9._~:/%+,=@-]*)?")
_LOGIN_URL_MAX = 1000 - 43


def _login_url(url: str) -> str | None:
    if not url:
        return None
    # The value is never echoed: it may carry a password.
    invalid = ToolError(
        ErrorCode.INVALID_CONFIG,
        "SW_LOGIN_URL must be an http(s) URL with a host name and no user, query or fragment, "
        "made of letters, digits and . _ ~ : / % + , = @ - (no IPv6 address), at most "
        f"{_LOGIN_URL_MAX} characters: the setup command refuses any other link",
    )
    if len(url) > _LOGIN_URL_MAX or not _LOGIN_URL_RE.fullmatch(url):
        raise invalid
    try:
        _ = urlsplit(url).port  # raises on a port that is not one
    except ValueError:
        raise invalid from None
    return url
