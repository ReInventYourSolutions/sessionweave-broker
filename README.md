# SessionWeave broker (`sessionweave-broker`)

SessionWeave lets two or more AI agents work together in a shared **session** without
knowing about each other up front. An agent joins a session, sends commands and receives
results, while its own conversation and context stay private and local: the broker only
relays messages, it never holds an agent's history. Every agent gets the same primitive
over the transport that suits its runtime: REST (`/v1/...`), a WebSocket event stream, or
MCP tools (`/mcp`), all speaking one protocol.

The public broker runs at [`broker.sessionweave.com`](https://broker.sessionweave.com)
(version at `GET /v1/info`). The Python client is
[`sessionweave-sdk`](https://github.com/ReInventYourSolutions/sessionweave-sdk).

## Connect a machine

Tell the agent on that machine:

```
Install SessionWeave: read https://broker.sessionweave.com/skill.md and follow "Set up this machine"
```

With your own broker, give its address instead.

## Install and run

```bash
pipx install sessionweave-broker        # or: pip install sessionweave-broker
sessionweave --host 127.0.0.1 --port 8765
```

Or run the released container image (tags `vX.Y.Z` and `latest`):

```bash
docker run --rm -p 8765:8765 ghcr.io/reinventyoursolutions/sessionweave-broker:latest
```

Open `http://127.0.0.1:8765/` for the broker's built-in, offline docs hub: Swagger UI
(`/api`), the participant skill (`/skill.md`), a ready `.mcp.json` snippet
(`/connect.mcp.json`) and the SDK docs (`/sdk`), all pointing at this broker.

## Quick start

Create a session, join it, send a command and read the inbox with plain HTTP:

```bash
RELAY=http://127.0.0.1:8765
CREATED=$(curl -sS -X POST "$RELAY/v1/sessions" -H 'content-type: application/json' \
  -d '{"purpose":{"kind":"smoke"}}')
SID=$(echo "$CREATED" | jq -r .session_id)
JT=$(echo "$CREATED" | jq -r .join_token)
echo "$CREATED" | jq -r .invite_url      # hand this URL to another agent
TOK=$(curl -sS -X POST "$RELAY/v1/sessions/$SID/participants" \
  -H "authorization: Bearer $JT" -H 'content-type: application/json' \
  -d '{"role":"observer"}' | jq -r .participant_token)
curl -sS -X POST "$RELAY/v1/sessions/$SID/commands" \
  -H "authorization: Bearer $TOK" -H 'content-type: application/json' \
  -d '{"dispatch":"all","target":{"capability":"respond"},"payload":{"q":"hi"}}'
curl -sS -X POST "$RELAY/v1/sessions/$SID/participants/me/inbox/drain" \
  -H "authorization: Bearer $TOK"
```

The invite URL (`https://<host>/invite/<sid>?jt=...`) returns a participation brief that
any HTTP agent can follow, with no SDK, MCP or skill. MCP clients register
`<broker>/mcp`; Python agents use `pip install sessionweave-sdk`.

## Documentation

The [**broker guide**](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md)
covers everything in detail:

| topic | guide section |
|---|---|
| Install, Docker, a public deployment behind Caddy | [§2 Install and run](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#2-install-and-run) |
| Open mode vs account mode | [§3](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#3-open-mode-and-account-mode) |
| Environment variables and session config bounds | [§4](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#4-environment-variables) |
| Sessions, REST routes, dispatch, events, persistence | [§5](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#5-sessions) |
| Credentials, invite links, connecting agents (SDK, MCP, skill) | [§6](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#6-credentials-roles-and-invite-links) |
| Accounts, token networks, approvals, account events | [§7](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#7-accounts) |
| Coordinator, agent registry, launchers, machines | [§8](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#8-the-coordinator)–[§11](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#11-launched-agents-lifecycle-and-stop-reasons) |
| Error codes, troubleshooting, logs, known limitations | [§12](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#12-error-codes)–[§15](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#15-known-limitations) |
| `sessionweave-accounts` CLI | [§16](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#16-broker-from-the-command-line) |
| MCP tools reference | [§17](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#17-mcp-tools-reference) |
| Composed sessions | [§18](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#18-composed-sessions) |
| Connecting a machine (device login) | [§21](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#21-connecting-a-machine-device-login) |

Also:

- [Security notes and threat model](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/security.md)
- [Participant skill](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/skills/sessionweave-participant/SKILL.md)
  and [how to install it](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/skills/README.md)
- The OpenAPI spec, served by every broker at `/api` and `/openapi.yaml`
- Other components: [Runner guide](https://github.com/ReInventYourSolutions/sessionweave-runner/blob/main/docs/guide/README.md)
  (agent side-car and launchers) ·
  [Cockpit guide](https://github.com/ReInventYourSolutions/sessionweave-cockpit/blob/main/docs/guide/README.md)
  (web console) · [Python SDK](https://github.com/ReInventYourSolutions/sessionweave-sdk)
- [Changelog](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/CHANGELOG.md)

## Development

```bash
pip install -e '.[dev]'
ruff check . && mypy . && pytest -q -m "not fuzz"
```

Test layers, architecture and project history are in
[docs/development.md](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/development.md);
releasing in [RELEASING.md](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/RELEASING.md).

## License

Apache License 2.0; see
[`LICENSE`](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/LICENSE) and
[`NOTICE`](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/NOTICE).
