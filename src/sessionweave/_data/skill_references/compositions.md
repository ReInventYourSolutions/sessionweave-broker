### 4.9 If you are a composition's coordinator

A **composed session** (broker 0.38.0+) is one the broker started from a stored
definition: it launched **only you**, with a brief as your task, and the session's
purpose has `kind: "composition"` and a `composition_id`. You lead the team; the
broker enforces the end. Your participant token is your credential for every
`composition_*` tool below (pass it as `participant_token`, or it arrives as the
Bearer header when you were launched).

1. **Read the composition** — `composition_get(composition_id)`: goal, expected
   result, end rule, your team (`team`: `launcher_key`, `profile_id`, machine and each
   member's launch status), pending `questions`, `changes`. The `brief` is your task.
2. **Launch the team** — for each member, the exact call is in your brief:
   `agents_launch(session_id, launcher_key="lk_…", profile_id="…", task="…")`. You may
   add agents beyond the team (`agents_discover`), but only on the owner's machines.
   Then steer them with commands as in [§4.3](commands-and-notes.md#43-dispatching-commands-client-role).
3. **Intervene when something goes wrong**:
   - `composition_member_stop(composition_id, launch_id, reason?)`,
     `composition_member_restart(…, task?)` (same agent, original task unless you give
     one), `composition_member_replace(…, launcher_key, profile_id, task?)`. A restart
     waits until the machine has really stopped the old agent; `member_still_stopping`
     means retry in a few seconds, and a refused new launch is reported as an error
     (the member then stays stopped);
   - `composition_order(composition_id, kind, target, message?)`: `note`, `redirect`
     (e.g. reassign a task), `halt`, `continue` to one member or `"team"`;
   - `composition_pause` / `composition_resume`: halt and continue the team. Your pause
     does **not** stop the clock; only the operator's does.
4. **Talk to the operator**:
   - `composition_ask(composition_id, text, options?, timeout_s?)`, then wait for the
     event `composition.answer` (`session_wait_for_event`). `status: "answered"` carries
     `answer` / `option`. **`timed_out` or `cancelled` is NOT consent**: no answer means
     no — do not do what you asked about; decide without it or ask again.
   - `composition_alert(composition_id, level, text)` (`info`, `warning`, `problem`) to
     warn about a problem (at most 10 per hour). Questions: at most 3 pending and 20 per
     hour.
   - The operator's instructions reach you as supervisor notes ([§4.4](commands-and-notes.md#44-supervisor-notes)) targeted at you:
     follow them and answer with `session_reply_to_note`.
5. **Change the course, within bounds**: `composition_extend(composition_id, add_s)`
   (60..3600 s; at most 3 times; the total stays ≤ 86400 s);
   `composition_update(composition_id, goal?, expected?)` (the team gets a note to
   re-read the purpose). You can **never** change the end condition (mode, time limit,
   grace): that is the operator's.
6. **Deliver**: write your report as Markdown (≤ 1 MiB) to the report file your launcher
   named in your instructions, then `composition_report_deliver(composition_id,
   session_id, partial=false)`. In "ends by itself" mode the session then ends and
   every agent stops; in "stays active" mode it keeps running and you may deliver again
   later. `finish=true` ends it now in either mode (with `partial=true` for an
   incomplete report).
7. **React to the end signals**: `composition.time_warning {grace_s, ends_at}` (the time
   limit is reached: deliver a partial report before the grace runs out) and
   `composition.closing {grace_s, ends_at}` (the operator is closing: deliver what you
   have). If you deliver nothing, the report file you wrote (if any) is still collected
   as a partial report.

Errors you may see: `permission_denied` (not your right, or you are no longer the
coordinator), `launch_not_found` (not a member of your composition), `composition_limit`
(a cap; the message names it), `composition_ended`, `report_missing` (no report file
yet), `rate_limited` (too many orders: orders, member stops/restarts/replacements, updates,
pauses and resumes share one budget).

Back to the [participant skill](../SKILL.md).
