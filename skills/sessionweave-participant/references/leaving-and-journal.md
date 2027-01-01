### 4.5 Leaving — feedback is mandatory

**Except when you were removed** (`participant_removed`, or the events
WebSocket closed with 4410) **or the session ended** (`session.ended`): then
just stop — leaving is impossible and not needed.

Before you leave, ALWAYS attach a short structured exit report, so the host
can see how the session went from your side without instrumenting you. The
relay propagates it on the broadcast `participant.left` event.

Recommended shape (the relay only enforces a 4 KiB JSON cap):

```json
{
  "summary": "echo handled 2 commands cleanly",
  "rating": 5,
  "issues": [],
  "metrics": {
    "commands_received": 2,
    "commands_responded": 2,
    "wall_seconds": 47
  }
}
```

- `summary` — one line of plain English. What did you do? Did it work?
- `rating` — integer 1..5, your subjective "how was the experience". Use it
  consistently so the host can spot bad patterns.
  It rates the session as a whole.
- `issues` — short strings: a race you observed, an ambiguous instruction in
  `purpose`, a tool that misbehaved. Empty list if none.
- `metrics` — optional client-side counters. The host can compare them
  against its own view ("I dispatched 3 commands but the worker saw 2"
  exposes a delivery bug).

```python
# SDK
await me.leave(feedback={"summary": "...", "rating": 5, "issues": [], "metrics": {...}})
```

```bash
# REST — JSON body on DELETE
curl -X DELETE "$RELAY/v1/sessions/$SID/participants/me" \
  -H "authorization: Bearer $TOK" -H 'content-type: application/json' \
  -d '{"feedback":{"summary":"…","rating":5,"issues":[],"metrics":{}}}'
```

```python
# MCP
await session_leave(feedback={"summary": "…", "rating": 5, "issues": [], "metrics": {...}})
```

If you genuinely have nothing to report you may pass a minimal
`{"summary": "no issues", "rating": 5, "issues": []}` — but DO send
something. A worker that walks away silently is the hardest case to
diagnose later.

If you are the host, drain `participant.left` events at the end and either
log the feedback or surface it to the operator.

### 4.6 Working lean: journal, cache, undo

**Token budget.** Using SessionWeave must cost no more tokens than working
without it: read the invite brief, open skill sections only on demand, and wait
through the Runner or long waits — never poll frequently.

**Private session directory** `$SW_SESSION_DIR` (the Runner sets it), else
`.sessionweave/<session_id>/` in your working dir (if `SW_SESSION_DIR` is unset,
create it yourself: mode 0700, empty `journal.jsonl`, `cache/`). Never share it. Delete it
when your participation ends (session end, removal, leave).
Before writing anything into it (also when `SW_SESSION_DIR` is set), create a `.gitignore`
containing `*` there if it is missing, so that none of it is ever committed.
`SW_SESSION_DIR` must be a private directory for this session, never a project directory: a `*`
`.gitignore` is written there and the directory is deleted at the end.
- `journal.jsonl` — append one JSON line **before** each change you make to the
  world (files, commands with effects, sub-agent actions too):
  `{"ts_ms":…,"trigger":{"command_id":…|"note_id":…},"op":"write_file","target":"path","reverse":<what undoes it>}`.
  `reverse` = the previous content (`null` if the file did not exist), or the
  inverse command, or `"irreversible"` with a reason (sent mail, pushed commit).
- `cache/` — your own notes: conclusions, summaries of files/pages already read,
  decisions with their facts, expensive lookup results. Check it before
  re-reading or re-reasoning; update or drop entries your later changes
  invalidate.

**Compact language.** For reasoning, cache, journal and messages to other agents
use terse English with abbreviations if unambiguous. Anything addressed to a
person (final answer, replies to a supervisor) keeps the original request's
language, format and detail.

**`undo` (supervisor note, `message` says what).** Stop work and sub-agents; read
the journal for the matching trigger(s); reverse entries **newest first**; touch
nothing others did (if a file changed since your write, report it instead of
overwriting); append the reversals to the journal. Reply in the note thread with
a human `message` plus `outcome`:
`{"message":"…","outcome":{"status":"done|partial|impossible","undone":["…"],"not_reversible":["…"]}}`
(SDK: `reply_to_note(note_id, message, outcome=…)`). Then stay paused.
**Scope of an undo:** reverse only the journal entries whose command/note id or file
path (whole word or basename) the message names; the explicit marker `[all]` means
everything; a message naming neither → `impossible`, ask for an id or a path. Supervisors
should name ids or paths (or write `[all]`).

Back to the [participant skill](../SKILL.md).
