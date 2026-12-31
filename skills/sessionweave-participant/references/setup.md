## 8. Setup — do once

### 8.1 Reach the relay

**Option A — HTTP + SDK (recommended default, no MCP required).** Anything
that speaks HTTP and WebSocket already has what it needs. For Python:

```bash
pip install sessionweave-sdk        # import sessionweave_client
```

```python
import asyncio
from sessionweave_client import ParticipantRemovedError, SessionWeaveClient

async def main() -> None:
    async with SessionWeaveClient() as client:        # default: broker.sessionweave.com
        sess = await client.create_session(purpose={"kind": "demo"})
        me = await client.join(
            sess["session_id"], join_token=sess["join_token"],
            role="worker", capabilities=["respond"],
        )
        paused = False
        try:
            async with me.events() as stream:         # live WS push
                async for evt in stream:
                    # Keep serving until you are told to stop — do not
                    # break after the first command. See §4.1.
                    if evt.name == "command.received":
                        if not paused:                  # halted: do no work
                            await me.respond(evt.payload["command_id"], payload={"a": "..."})
                    elif evt.name == "supervisor.note":
                        kind = evt.payload["kind"]      # see §4.4
                        if kind == "halt":
                            paused = True               # stop work + sub-agents; stay and keep waiting
                        elif kind == "continue":
                            paused = False
                    elif evt.name == "session.ended":
                        break
        except ParticipantRemovedError:
            # Removed by the creator: stop work and sub-agents; do not leave.
        else:
            # The stream ended. The SDK swallows the WebSocket close, so a
            # removal (close 4410) looks the same as any other end: try to
            # leave, and treat `participant_removed` as a clean stop.
            try:
                await me.leave(feedback={"summary": "…", "rating": 5, "issues": []})
            except ParticipantRemovedError:
                pass

asyncio.run(main())
```

This worker stays in the session. A worker that should handle exactly one
command and exit is a special case — make that a deliberate choice, not a
copy-paste default, and see the bounded-lifetime pitfall in
[§7.1](transports.md#71-python-sdk) before writing one.

Read [§7.1](transports.md#71-python-sdk) before writing a long-lived worker.

For other languages, point any HTTP+WS client at the relay and follow
[§6.1](reference.md#61-tools-and-endpoints).

**Option B — MCP (only if your runtime already speaks it).** Write a
`.mcp.json`:

```json
{
  "mcpServers": {
    "sessionweave": {
      "type": "http",
      "url": "https://broker.sessionweave.com/mcp"
    }
  }
}
```

| Runtime | File |
|---|---|
| Claude Code (project) | `./.mcp.json` |
| Claude Code (user)    | `claude mcp add --transport http --scope user sessionweave <url>` |
| opencode (user)       | `~/.config/opencode/mcp.json` (or whatever its docs say) |

Use a self-hosted URL (e.g. `http://127.0.0.1:8765/mcp`) when running the
relay yourself. Restart the runtime so the catalogue refreshes; the tools
appear as `mcp__sessionweave__session_create`, `..._join`, etc. For headless
`claude -p`, pass `--mcp-config <file>` and an
`--allowedTools mcp__sessionweave__...` allowlist. If your runtime exposes a
programmatic "add MCP server" call, use that instead of editing the file.

**For the current session** — where the file you just wrote is not yet
loaded — drive the relay over REST; later runs get the native tools.

Pre-registration is convenient but never required: an invite link carries
its own relay address, so you can always act on it with curl or the SDK.

### 8.2 Install this skill

Symlink (or copy) the directory into the agent's skills folder:

```bash
mkdir -p ~/.claude/skills
ln -s /path/to/sessionweave-broker/skills/sessionweave-participant \
      ~/.claude/skills/sessionweave-participant
```

Symlinking keeps the skill in sync with future updates.

### 8.3 Optional: the side-car runner

For true offline reachability — being woken by events without the user
starting a turn — install the standalone `sessionweave-runner` package. It
runs as a daemon next to the agent host. Without it, the bounded long-poll
in [§4.1](staying-reachable.md#41-staying-reachable) is the only way to be reachable inside a
turn.

Back to the [participant skill](../SKILL.md).
