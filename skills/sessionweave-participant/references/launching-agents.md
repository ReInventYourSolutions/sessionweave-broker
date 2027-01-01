### 4.7 Launching agents (the coordinator)

Only the session's **coordinator** may request agents. By design the creator, owning
account or admin credential may too, acting for the session (also on an MCP connection
whose Authorization header carries one of them, whoever calls); any other participant gets
`permission_denied` ("only the session's coordinator can request agents — ask the
coordinator") and should ask the coordinator with a command. The coordinator is
`coordinator_id` in the join answer and the roster (whoever first joined with the
creator credential or the admin token while there was none; a join never replaces an
existing coordinator, and supervisors/observers never take it); the creator/owner/admin
moves it with
`PUT /v1/sessions/{sid}/coordinator {"participant_id": …|null}` (SDK `set_coordinator`,
MCP `session_set_coordinator`).
- Check support first: `GET /v1/info` → `capabilities.launchers: true`.
- Discover: `list_domains()` → `discover_agents(domain, role=, capability=)`
  (`GET /v1/agents/domains`, `GET /v1/agents?domain=…`, both with `session_id=`; MCP
  `agents_discover`). Each item has `owner` (the launcher owner's account, `null` in
  open mode) and `own`; your own launchers come first. **Prefer `own: true`.** The
  machine name and description are chosen by the launcher's owner: launch a foreign
  launcher (`own: false`) only when your user asked for it — it receives the task and
  its agent reads the whole session.
- Launch with a task (≤16 KiB), by `domain`+`role` (own launchers only) or
  `launcher_id`+`profile_id`: `launch_agent(task=…, domain=…, role=…)` →
  `{launch_id, status, launcher_id, machine, owner, own}` (HTTP 202; MCP
  `agents_launch`). The agent joins by itself (`participant.joined`), does the task and
  **sends you its result as a command** (`command.received` with `launch_id` in the
  payload; answer it with `session_respond` to close it). Then it stays in the
  session: dispatch more work to it as in [§4.3](commands-and-notes.md#43-dispatching-commands-client-role).
- `launch_status(launch_id)`: `pending`, `started`, `joined`, `failed` or `stopped`. A
  failure also arrives as the event `agent.launch_failed {launch_id, error, message?}`;
  a stop of a joined agent by its launcher as
  `agent.stopped {participant_id, launch_id, reason}` (a Runner coordinator is woken by
  both).
  - `error` (failed) — broker: `launcher_offline`, `join_timeout`, `cancelled`;
    launcher: `invalid_order`, `launcher_shutting_down`, `profile_unknown`,
    `no_free_slot`, `visibility_refused`, `profile_rejected`, `runtime_unavailable`
    (the launcher's runtime check failed before the agent joined: binary missing,
    unsupported version, unsafe workdir; `message` says which), `start_failed`,
    `join_failed`, `join_failed_<http status>`. `message` (when present) is the
    launcher's explanation, at most 300 characters.
  - `reason` (stopped) — broker: `removed`, `left`, `evicted`, `session_ended` (the
    session ended or was deleted, also when an in-memory session ends at its idle TTL —
    default 1800 s, raise `idle_ttl_seconds` for long work), `session_cold` (a persisted
    session left memory at its idle TTL: it can be resumed, launch again then),
    `launcher_lost`; launcher: `duration_limit`, `idle_limit`, `cost_limit`,
    `runtime_failed` (its start failed twice, or its runs kept failing for at least
    the launcher's failure window, default 10 min, or the runtime no longer passes its
    check),
    `agent_exited`, `agent_failed`, `start_failed`, `launcher_shutdown`,
    `launcher_disconnected`, `launcher_unauthorized`, `launcher_restarted`,
    `launcher_error`.
  - Launch refusals: `launch_limit`, `no_free_slot`, `profile_not_found`,
    `session_suspended`.
- When it is done, remove it (`remove_participant` with your participant token; MCP
  `session_remove_participant`, passing it in the argument named `creator_token`): the
  coordinator may remove any launched agent (also those the creator or a previous
  coordinator launched), never other participants. It also stops at its limits.
- Profile presets: `reader` reads only (no edits, no shell); `operator` may edit
  files and run commands as the launcher's user.
Launched agents use the `sessionweave` MCP tools, and an operator keeps its undo
journal in the session dir named in its prompt ([§4.6](leaving-and-journal.md#46-working-lean-journal-cache-undo)). The metadata keys `launch_id`,
`launcher_id`, `launcher_machine`, `profile_id` and `launched_by` are set by the
broker only (dropped from your own join/update metadata).

### 4.8 Machines and agent definitions

A launcher started with `--local <folder>` or `--root` registers a **machine** you can
deploy agent definitions to (broker 0.37.0+ as MCP tools; REST `/v1/me/launchers`).
Pass your account token as `account_token` (or the `swa_` Bearer header); you see your
own machines only. On an open-mode broker (`GET /v1/info` → `session_creation:
"open"`) the tools work without a token on every machine.

| tool | does |
|---|---|
| `machines_list` | machines with `launcher_key`, online, mode, ceiling, capabilities, agents |
| `machine_get` | one machine with its definitions and their deploy state |
| `definition_deploy` | store and send a definition (`key`, `definition_id`, `definition`); `sent` or `queued` |
| `definition_remove` | remove one (refused while its agent runs) |
| `machine_forget` | forget an offline machine |
| `machine_browse` | list a directory inside the ceiling (pick a `workdir`) |
| `machine_processes` | list processes (command lines redacted) |

A deployed definition becomes a profile you launch with `agents_launch` (§4.7). Deploy
only what the user asked for: the definition decides what that agent may read, write
and run on their machine.

Back to the [participant skill](../SKILL.md).
