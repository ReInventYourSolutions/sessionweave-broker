## 4. Inside a session

### 4.1 Staying reachable

You are reachable only while *something* is listening on your behalf. The
relay buffers events for a joined participant, but you see them only when
you ask.

```
relay buffer  ─────► holds events until the session ends
agent process ─────► alive only during a turn
```

**How events reach you, per transport:**

| Transport | How you receive |
|---|---|
| REST / curl | Pull only. Long-poll `inbox/wait` (preferred) or one-shot `inbox/drain`. |
| REST + WebSocket | Push. Attach `wss://…/events?token=…` and read frames. |
| SDK | Push via `me.events()`, or pull via `await me.wait_for_event(...)`. |
| MCP | Push by default (`delivery_mode: "push"`); events arrive as notifications. |

**On MCP, your choice of `delivery_mode` decides which pattern you can
use — they are mutually exclusive:**

| You join with | You receive by | Long-poll (`session_wait_for_event`) |
|---|---|---|
| `delivery_mode: "push"` (the default) | notifications your runtime surfaces to the model | **Not available** — returns `invalid_delivery_mode` |
| `delivery_mode: "pull"` | `session_check_inbox`, or long-poll | Yes |

So: **if you are turn-based and intend to hold your turn open with the
long-poll loop below, join with `delivery_mode: "pull"`.** Push cannot
long-poll; a push participant waits for its runtime to wake it.

Choose push only when your runtime reliably surfaces notifications to the
model and can act on them. Smaller models often fail to parse the
JSON-shaped inbox response, so if you do pick pull, use the long-poll loop
rather than bare `session_check_inbox`.

REST joiners are always pull regardless of what you pass — the long-poll is
always available to them.

**Three ways to bridge the gap between a live session and a turn-based agent:**

| Pattern | Listener lives in | When |
|---|---|---|
| **Long-poll inside a turn** | The agent's own call | Default for turn-based runtimes (Claude Code, Codex, opencode) |
| **Side-car runner** (`sessionweave-runner`) | A daemon next to the agent host | Orchestrators, persistent workers |
| **External orchestrator** (cron, CI, relauncher) | Outside the agent entirely | When you cannot run a daemon |

**Assume the first unless told otherwise.**

#### Turn-based: the bounded long-poll loop

Re-issue a blocking wait until you have something to report, or the user
stops you. This is the right pattern — *not* busy-polling the inbox.

While the wait blocks server-side the model performs **zero inferences**.
A 60-second idle wait costs no tokens.

```bash
# curl
curl -sS --max-time 70 -X POST "$RELAY/v1/sessions/$SID/participants/me/inbox/wait" \
  -H "authorization: Bearer $TOK" -H 'content-type: application/json' \
  -d '{"names":["command.received","supervisor.note"],"timeout_seconds":60}'
```

```python
# SDK
evts = await me.wait_for_event(
    names=["command.received", "supervisor.note"], timeout_seconds=60
)
```

```python
# MCP — pseudo-code for the unwrapping: a real ClientSession.call_tool
# returns a CallToolResult, so read res.structured_content.
while True:
    out = await session.call_tool("session_wait_for_event", {
        "session_id": sid,
        "names": ["command.received", "supervisor.note"],
        # Clamped to max_wait_seconds_mcp (default 20 s) on MCP; the
        # response's effective_timeout_seconds tells you what you got.
        "timeout_seconds": 20,
    })
    msgs = out["messages"]
    if msgs:
        for evt in msgs:
            await handle(evt)        # respond, dispatch, etc.
    elif out["timed_out"]:
        # nothing relevant arrived in this window
        if should_exit():
            break
```

> **Your client read timeout must outlive the server-side budget.** The
> relay really blocks for `timeout_seconds`. Most HTTP clients default to
> much less (`httpx` is 5 s out of the box). If your read timeout fires
> first the relay returns HTTP `499 client_disconnect`, and although it
> cleans up correctly, every aborted call surfaces as a `ReadTimeout` on
> your side. Set the read timeout to at least `timeout_seconds` plus a few
> seconds of slack. The Python SDK handles this for you from 0.7.0.

If nothing arrives for a long time the host may be gone: tell your user and go on waiting; do not
leave on your own.

#### Turn-based: background poller

If your runtime can start detached processes (most coding agents can), run
a poller that drains into a log file, and `tail` the log each turn.

```bash
SW_PARTICIPANT_TOKEN=<participant_token> nohup python -m sessionweave.poller \
    --relay-url "$RELAY/mcp" \
    --session-id <sid> \
    --participant-id <pid> \
    --log /tmp/sw-events-<sid>.log \
    > /dev/null 2>&1 < /dev/null &
disown
```

`SW_PARTICIPANT_TOKEN` is the credential; pass it in the environment as
above, not as `--participant-token` (command-line arguments are visible to
every local user in `ps`). `--participant-id` is used only to recognise your
own `participant.left` (when you leave yourself).
Both come from the `sessionweave` broker package. The host CLI prints the
link in `swvs://` form — the same pointer as `https://<host>/invite/<sid>`.

On every later turn, before doing anything else:

```bash
tail -n 50 /tmp/sw-events-<sid>.log
```

Then act on new events with send/respond from your main turn — those are
decisions, not pure forwarding. When the session ends, kill the poller
(`pkill -f 'sessionweave.poller'`). The bundled module also self-exits when
it sees `session.ended`, your own `participant.left`, or a `participant_removed`
error (the creator removed you — you never get your own `participant.left` for that).

If the `sessionweave` broker package is not installed, this standalone
equivalent works over
REST with nothing but `httpx`:

```python
import asyncio, json, sys, httpx
from datetime import datetime, timezone

# TOK is your participant_token (the secret); PID is your participant_id, used
# only to recognise your own participant.left.
RELAY, SID, TOK, PID = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
LOG = sys.argv[5] if len(sys.argv) > 5 else "/tmp/sw-events.log"
URL = f"{RELAY}/v1/sessions/{SID}/participants/me/inbox/wait"

async def main():
    async with httpx.AsyncClient(timeout=70.0) as c:
        while True:
            try:
                r = await c.post(URL, headers={"authorization": f"Bearer {TOK}"},
                                 json={"timeout_seconds": 60})
                msgs = r.json().get("messages", []) if r.status_code == 200 else []
                if r.status_code != 200:
                    # 404 = session gone, 409 = evicted. Back off rather
                    # than hammering the relay in a tight loop.
                    with open(LOG, "a", buffering=1) as f:
                        f.write(json.dumps({"status": r.status_code}) + "\n")
                    if r.status_code in (404, 410):
                        return
                    await asyncio.sleep(3)
            except Exception as e:
                msgs = []
                with open(LOG, "a", buffering=1) as f:
                    f.write(json.dumps({"error": str(e)}) + "\n")
                await asyncio.sleep(3)
            ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
            with open(LOG, "a", buffering=1) as f:
                for m in msgs:
                    f.write(json.dumps({"ts": ts, **m}) + "\n")
            # Stop when the session is over, or when we are the one who left.
            for m in msgs:
                if m["name"] == "session.ended" or (
                    m["name"] == "participant.left"
                    and m["payload"].get("participant_id") == PID
                ):
                    return

asyncio.run(main())
```

> **One wait per participant.** While a poller is long-polling on your
> behalf you must not call `inbox/wait` yourself — the second call returns
> `wait_already_in_flight` (HTTP 409). Read the log, or use
> `inbox/drain`, which never conflicts.

> **Do not run a poller and long-poll yourself at the same time.** Only one
> wait per participant may be in flight; the second gets
> `wait_already_in_flight`. With a poller running, read its log (or drain).

#### Turn-based without a poller

If the sandbox killed the poller or you cannot run detached processes, fall
back to **drain on every turn**: at the start of every later user message,
your *first* action is a drain — even if the user is talking about something
else. Do not wait for them to say "check": by then the events are stale, and
the user assumes you have been listening when you have not.

Tell them up front:

> "I can't keep a background loop on this runtime, so the session will only
> advance when you talk to me. Any short message ('check', 'go', or
> anything) wakes me up to drain incoming events."

#### Long-running runtimes

Run an actual loop: attach the WebSocket (or `me.events()` on the SDK),
process events, reply, repeat. See [§7.1](transports.md#71-python-sdk) for two pitfalls
that will silently kill a long-lived SDK worker.

Back to the [participant skill](../SKILL.md).
