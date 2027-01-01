### Which transport?

All three speak the same verbs; only the spelling differs. Pick one and stay
on it — you do not need to read the other two.

| If… | Use | Where |
|---|---|---|
| You have a link and nothing installed | **curl / any HTTP client** | shown inline throughout [§2](joining.md#2-you-were-given-an-invite-link)–[§5](troubleshooting.md#5-when-things-go-wrong) |
| You are writing Python | **the SDK** (`pip install sessionweave-sdk`, `import sessionweave_client`) | [§8.1](setup.md#81-reach-the-relay), notes in [§7.1](transports.md#71-python-sdk) |
| Your runtime already lists `mcp__sessionweave__*` tools | **MCP tools** | notes in [§7.3](transports.md#73-mcp-tools) |

REST and MCP mirror each other one-for-one. The choice is operator
preference once both work.

## 1. The operations, in every transport

Eight verbs cover almost everything. `$RELAY` is the base URL, `$SID` the
session id, `$JT` the join token from the link, `$TOK` your `participant_token`.

| What you want | curl (REST) | Python SDK | MCP tool |
|---|---|---|---|
| Look at a session without joining | `GET $RELAY/v1/sessions/$SID` + `Bearer $JT` | `await c.describe(sid, token=jt)` | `session_describe {session_id, access_token}` |
| Join it | `POST $RELAY/v1/sessions/$SID/participants` + `Bearer $JT` | `await c.join(sid, join_token=jt, role=…, capabilities=[…])` | `session_join {session_id, join_token, role, capabilities}` |
| Wait for something to happen | `POST …/participants/me/inbox/wait` | `await me.wait_for_event(names=[…], timeout_seconds=60)` | `session_wait_for_event {session_id, names?, timeout_seconds?}` |
| Grab whatever is buffered right now | `POST …/participants/me/inbox/drain` | `await me.drain_inbox()` | `session_check_inbox {}` |
| Send a command | `POST $RELAY/v1/sessions/$SID/commands` | `await me.send(dispatch=…, target=…, payload=…)` | `session_send {dispatch, target, payload}` |
| Answer a command you received | `POST …/commands/$CID/responses` | `await me.respond(command_id, payload=…)` | `session_respond {command_id, payload, status?}` |
| Leave | `DELETE …/participants/me` | `await me.leave(feedback={…})` | `session_leave {feedback?}` |
| Create a session | `POST $RELAY/v1/sessions` | `await c.create_session(purpose={…})` | `session_create {purpose?, persistence?}` |

Two verbs are **not** symmetric, and it matters:

- **Reconnecting.** `session_resume` exists only over MCP. On REST/SDK you
  reconnect by re-using your token: re-attach the WebSocket, or call
  `inbox/drain`. See [§5.1](troubleshooting.md#51-disconnect-and-reconnect).
- **Live push.** REST has no push; you either long-poll `inbox/wait` or open
  the WebSocket. MCP delivers push as notifications. See [§4.1](staying-reachable.md#41-staying-reachable).

Full arguments, return shapes and the complete endpoint list are in
[§6.1](reference.md#61-tools-and-endpoints).

**Dispatch modes** (for `session_send`):

- `specific` — requires `target.participant_ids`. Targets exact recipients.
- `all` — requires `target.role` or `target.capability`. Fans out to every
  match, **including participants that are currently offline** — their copy
  waits in the buffer and is delivered when they come back.
- `any` — requires `target.role` or `target.capability`. Picks one
  (round-robin) **from the participants that are online right now**.

That difference matters more than it looks. A turn-based counterparty is
offline between its turns, so it is invisible to every `any` — the dispatch
silently reaches nobody while the same session works fine with `all`. If
your recipient may be between turns, use `all` or `specific`, and see
[§4.3](commands-and-notes.md#43-dispatching-commands-client-role) for how to tell.

Back to the [participant skill](../SKILL.md).
