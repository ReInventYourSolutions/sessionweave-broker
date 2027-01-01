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

## Device login

A machine asks for a login without a credential; an approver (the admin, or a Cockpit user
for their own account) says yes; the machine collects an ordinary token once
([guide §21](guide/README.md#21-connecting-a-machine-device-login)).

- The requester's text (label, host name, account name) comes from a stranger: it is
  cleaned and length-capped, and proves nothing. The approver checks the **code** with the
  person asking. Approving a code somebody else sent you connects their machine to the
  account.
- **What one approval of a stranger's link gives away:** an ordinary token of your account,
  with no expiry and no network limit. With it the stranger reads your sessions, deploys and
  starts agents and so runs commands on your connected machines, and makes more tokens. If you
  approved one you should not have: **revoke that token** (the Cockpit, My broker tokens, or
  `token-revoke`). That now also ends every token made with it, at any depth. Look as well at
  the agent definitions and sessions of your machines: what was deployed stays.
- **Compare the broker address.** Setup prints `Broker: <address>` beside the link, the agent
  shows both, and the approval page shows the broker's address: they must be the same, else
  deny. The link comes from the broker, so a false one can pass the request on to the real
  broker, send you through its own page and rewrite the address carried in the link; only your
  comparison with what the machine printed catches that. The curl way prints no such line: the
  agent says which address it called.
- **A token that replaced itself** (`revoke_token_id` naming the token that asks) leaves the
  list of active tokens; its successor shows which token made it (`minted_by`), and revoking
  either of the two ends the successor.
- Only a hash of the device code is kept; codes and tokens never reach a log, an event or
  the database. Requests live in memory.
- The machine's routes refuse web pages (`Origin`, `Sec-Fetch-Site`); limits go by client
  address.
- **Automatic activation** (`SW_AUTO_ACTIVATE_NETWORKS`, off by default) trusts the client
  address, so a proxy that adds no forwarding header, inside a listed network, lets everyone
  in. It approves machines by name whenever `SW_LOGIN_URL` is unset, also on a broker that
  has a Cockpit. With `any-name` the account name is the only credential. A name that only
  looks like an existing one is never approved automatically, and a sign-up is activated only
  for a plain name (ASCII letters, digits, spaces and `. _ @ -`): `José` waits for the
  administrator. Read
  [guide §21.3](guide/README.md#213-automatic-activation-optional-and-a-risk) before using it.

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
