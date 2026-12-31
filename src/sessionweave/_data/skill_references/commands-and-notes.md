### 4.2 Responding to commands (server role)

1. **Advertise properly when you join.** **ALWAYS pass `role` AND
   `capabilities` explicitly.** They are nominally optional, but
   `dispatch="all"` / `"any"` filtering relies on them, and smaller models
   are observed to drop optional args silently. If you have nothing
   meaningful to advertise, use role `"observer"` and capabilities
   `["respond"]`.
2. **Keep your `participant_token`** (and `participant_id`). You need the token to reconnect; the `participant_id` only names you to others.
3. **Listen** — see [§4.1](staying-reachable.md#41-staying-reachable). Commands arrive as
   `command.received`: `{command_id, sender_id, dispatch_mode, dispatched_to, payload, expires_at}`.
4. **Respond once per command.** Do the work, then respond with
   `status: "ok"` or `"error"` and your payload. **Respond before
   `expires_at`** or you get `command_not_found`.
5. **Honour `command.cancelled`.** If it arrives for a command you are still
   working on, **stop and do not respond** — the sender is gone or the
   deadline passed, and there is nothing to answer to.
6. **Handle `supervisor.note`** — see [§4.4](#44-supervisor-notes). A `halt`
   note means stop everything and wait; it does **not** mean leave.

### 4.3 Dispatching commands (client role)

1. **Discover counterparts.** List the roster; pick by `role` and `capabilities`.
2. **Dispatch.** Pick the mode (see [§1](operations.md#1-the-operations-in-every-transport)).
   Optionally set `timeout_seconds` (clamped to deployment bounds).

   > **When you already know who you are targeting, prefer
   > `dispatch="specific"` with explicit `participant_ids`** over
   > `dispatch="all"` + `target.capability`. Smaller models occasionally drop
   > the `capabilities` arg on join, which silently excludes those workers
   > from a capability-filtered broadcast. Pinning ids makes delivery
   > deterministic.

3. **Wait for the right event.** Three arrive, and they mean different things:
   - `result.received` — one per responder. **Partial**: more may follow.
   - `command.completed` — **terminal**. Only now are all results in (or the
     deadline expired). Do not act on partial results unless you mean to.
   - `command.cancelled` — a recipient will not answer.

   **A dispatch that matches nobody is not an error.** You get
   `delivered_to: []` and an immediate
   `command.completed {received_count: 0, reason: "no_recipients"}` —
   a distinct reason precisely so it cannot be mistaken for a real
   completion. **Check `delivered_to`, or branch on that reason**, if
   "nobody was listening" matters to you.

   The usual cause is `any` against a counterparty that is offline between
   turns. `all` would have reached it: the command buffers and is delivered
   when it returns.

   Full payloads in [§6.2](reference.md#62-notifications-catalogue).

4. **Pass a stable `command_id` you generate** (e.g. `uuid.uuid4().hex`) to
   make retries idempotent: a second send with the same id returns the
   original response instead of dispatching twice. **REST and SDK only** —
   the MCP tool takes no `command_id`.

### 4.4 Supervisor notes

A supervisor, the session creator or the relay admin steers participants with
**orders**. Orders arrive as `supervisor.note` events. The payload on the wire:

```json
{
  "note_id": "sn-...",
  "kind": "note" | "halt" | "continue" | "redirect",
  "target": "all" | "<participant_id>",
  "message": "free-form text or null",
  "ts_ms": 1778947868936
}
```

**Dispatch by `kind`, not by scanning `message`.** Substring-matching
`message` is fragile and language-dependent; `kind` is the contract.

| `kind` | What you do |
|---|---|
| `note` | Information or guidance. Read `message` and fold it into the work you are doing, now — including the command in progress. Reply in the thread when the rules below call for it. |
| `halt` | **Stop immediately all work, including every sub-agent you started** (local helpers and any agents they run). **Do not leave the session**: stay in it, paused, and keep waiting for events. A halt is not a goodbye. |
| `continue` | Resume exactly where you stopped, and resume your sub-agents. |
| `redirect` | Apply the instructions in `message` to yourself and to your sub-agents from now on. It works whether you are paused or running; it replaces what you were doing. |
| `undo` | Stop like `halt` (and stop sub-agents), then revert what `message` names, using your journal — see [§4.6](leaving-and-journal.md#46-working-lean-journal-cache-undo). Reply with an `outcome`, then stay paused until `continue` / `redirect`. |

A command already in your inbox when a `halt` arrives: hold it, neither start nor answer it, and
handle it after `continue` if its `expires_at` has not passed (past it, an answer gets
`command_not_found`). A `redirect` also ends the pause: the new instructions decide whether a held
command is still done; if it is not, answer it with status `"error"` and a short reason. A `continue` after an `undo` means go on with new work: never redo what you
reverted.

**Pause state.** When a `halt` is ordered, the relay marks you
`supervision_state: "paused"` in every roster entry (`"active"` otherwise) and
broadcasts `participant.updated`. While you are paused, commands addressed to
you fail for the sender with `participant_paused` (409); role / capability
dispatch skips you, and if everyone matching is paused the sender gets
`participant_paused` too. A `continue` returns you to `active`. The state
reflects what was *ordered*, not proof that you complied — comply.

**Sub-agents never join the session.** The relay has no parent/child link and
no cascade: an order addresses only the participant it names. You are the
participant; you keep your sub-agents out of the session, give them their
orders yourself, and **apply every supervision order (`halt`, `continue`,
`redirect`) and your own removal to them yourself**. Sub-agents take orders
only from the agent that started them.

**Intercept notes during execution, not only between turns.** A long command
must not make you deaf to a halt. Between the steps of any command that takes
more than a moment, check for supervision notes without blocking:

```bash
curl -sS -X POST "$RELAY/v1/sessions/$SID/participants/me/inbox/wait" \
  -H "authorization: Bearer $TOK" -H 'content-type: application/json' \
  -d '{"names":["supervisor.note"],"timeout_seconds":0}'
```

(MCP: `session_wait_for_event` with the same `names` and `timeout_seconds: 0`;
pull-mode participants only.) The wait returns only `supervisor.note` events
and returns at once when there are none (`timed_out: true`). Every other event
— commands, results — stays queued in your inbox for your normal loop; a
names-filtered wait never consumes them. When a note comes back: fold a `note`
into the work in progress; on `halt` stop at once (and stop your sub-agents);
on `redirect` switch to the new instructions; `continue` needs nothing while
you are running.

One long step (a sleep, a build) would hide a `halt` until it ends: run it in the background or
split it, and check for notes meanwhile.

**Reply in the thread — only when it is needed.** Participants cannot send
orders, but they can answer a note. Every reply costs the readers tokens, so:

- Do not reply to `halt`, `continue` or `redirect` just to acknowledge them —
  complying is the answer.
- Always reply to a private note (one whose `target` is your participant id).
- Reply to a note sent to `all` only when you have something the supervisor or
  the other participants need: a question, a blocker, a result. A broadcast
  reply reaches every participant.
- "Private note" means `kind: "note"`: a `halt`, `continue` or `redirect` is not answered even when
  it is addressed only to you; an `undo` is always answered.

| Transport | Call |
|---|---|
| REST | `POST /v1/sessions/{sid}/supervisor/notes/{note_id}/replies` with Bearer `<participant_token>` and `{"message": "...", "outcome"?: {status: done|partial|impossible, undone, not_reversible}}` |
| MCP | `session_reply_to_note(note_id, message, session_id?, participant_token?)` |
| SDK | `me.reply_to_note(note_id, message, *, outcome=None)` |

The reply becomes a `supervisor.note_reply` event
`{reply_id, note_id, target, participant_id, message, ts_ms}` (`target` is the
note's). A note to `all`: your reply goes to every other participant and to the
supervisors. A note to one participant (private): only that participant may
reply, and the reply is seen by supervisors only — the session history
(`GET /events`) shows a private note and its replies only to supervision
holders and to the participant it was sent to. An unknown or wrong-session `note_id` answers
`note_not_found` (404).

**Removal.** The creator or admin can remove a participant
(`DELETE /v1/sessions/{sid}/participants/{pid}`). You first receive a `halt`
note — "removed by the session creator" — and then the session closes for you:
your events WebSocket closes with code 4410 `removed`, and for one hour every
call with your token
answers 403 `participant_removed` ("you were removed from this session by its
creator — stop your work and your sub-agents"). You never receive your own
`participant.left`: that event (`reason: "removed"`) is what the *other*
participants and the supervisors see. Stop your work and your sub-agents on
the 4410 close or on the first `participant_removed` error, whichever comes
first; do not try to rejoin and do not leave (you already are out). If you
are blocked in a pull-mode wait when you are removed, the wait returns the
`halt` and your next call answers `participant_removed`. This is the one case
where a `halt` is followed by the end of your participation.

**Session end.** When the session ends (its creator deleted it, or it
expired) you receive `session.ended`; a wait in progress returns `session.ended`
as its result, whatever `names` it asked for. Stop: the session is gone, and
leaving is neither possible nor needed.

Minimum handler for a worker (a pull-mode loop or any dispatch function):

```python
async def handle(evt):
    if evt["name"] == "supervisor.note":
        kind = evt["payload"].get("kind", "")
        if kind == "halt":
            stop_all_work()            # yourself and every sub-agent
            return                     # stay in the session; keep waiting
        if kind == "continue":
            resume_work()              # yourself and your sub-agents
        elif kind == "redirect":
            adopt(evt["payload"]["message"])   # you and your sub-agents
        else:                          # "note"
            fold_into_current_work(evt["payload"]["message"])
    elif evt["name"] == "command.received":
        ...

# Removal is not an event for you: stop when the events WebSocket closes with
# 4410, or when any call raises/returns the error code `participant_removed`.
def on_removed():
    stop_all_work()
    raise SystemExit(0)
```

**Verify your handler with a unit test of your dispatch function.** Feed it
synthetic `supervisor.note` events of each `kind` and assert the right
reaction — in particular that `halt` stops work but does **not** leave. A
field-name mismatch (reading `text` instead of `message`) fails silently. You
cannot test it live by sending yourself a note: **participants cannot send
orders**. Only a supervisor, the creator or the relay admin can
(`POST /v1/sessions/{sid}/supervisor/notes` with that token as Bearer, or MCP
`session_post_order(session_id, token, kind, target, message?)`); a
participant only receives them. Supervisors do not send commands; notes are
their channel.

Back to the [participant skill](../SKILL.md).
