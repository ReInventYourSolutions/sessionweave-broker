# Security notes: threat model

What the broker protects, how, and what an operator must defend against. The
credentials themselves are described in the
[guide §6.1](guide/README.md#61-credentials); hardening a public broker is the
checklist in [guide §2.4](guide/README.md#24-compose-recipe-account-mode-behind-caddy).

## Model

Sessions are **transient and in memory** unless persistence is requested, and access is
controlled by scoped tokens. `GET /v1/info` advertises the model as
`"auth_model": "scoped-tokens-v1"`:

- **Join token**: 256-bit, valid 15 minutes, multi-use within that window, carried by the
  invite link (`?jt=`). Its holder may read the session and join it; expiry never
  affects participants already joined.
- **Participant token**: a secret returned once by the join, distinct from the
  `participant_id` (an identifier that authenticates nothing). It is the only credential
  for participant routes, the events WebSocket and `session_resume`.
- **Creator token**: returned once at creation: delete the session, change its purpose,
  mint join and supervisor tokens, join, read, supervise.
- **Supervisor token**: observe (firehose) and post supervisor notes; the creator can
  revoke each one.
- **Admin token**: the broker-wide `SW_ADMIN_TOKEN`. Unset means no admin access.
- **Account token** (account mode): see [guide §7](guide/README.md#7-accounts).
- The session id is **never** a credential, on any path.

Only SHA-256 digests of tokens are stored (in memory and in SQLite); comparisons are
constant-time. Failed-token attempts are throttled per (session id, source IP); a valid
token is never throttled.

## Participant hijack

`ConnectionManager.bind` is intentionally **last-resume-wins**: a second client presenting
the same `participant_token` displaces the first without notification. A leaked
participant token therefore lets its holder take over that participant until the session
ends.

## Leak channels to defend against

| channel | mitigation |
|---|---|
| HTTP access logs that record bearer headers | Strip `Authorization` at the reverse proxy (Caddy) or in the broker's log formatter. |
| WebSocket and invite URLs that carry `?token=` or `?jt=` | The broker redacts these values in its own access logs; check any proxy in front of it, and do not share screenshots of browser DevTools. |
| TLS-terminating proxies that log query strings (CDN, WAF) | Caddy does not by default; check any proxy in front of the broker. |
| Prometheus labels with per-participant cardinality (an earlier build) | Removed, with a structural test guarding it (#58). Protect `/metrics` with `SW_METRICS_TOKEN`. |

## Out of scope today

- Per-action scopes for participants: a participant may do everything a participant may
  do.
- Protection against concurrent binds beyond last-resume-wins.

Other known limitations (open mode trusting the network, creator-level credentials acting
for the coordinator) are listed in [guide §15](guide/README.md#15-known-limitations).
