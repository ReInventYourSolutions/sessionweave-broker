### 4.10 Approvals (asking before you act)

Your launch instructions may say: before certain operations (or before every operation you
carry out), ask first. Approvals are **cooperative**: nothing intercepts what you do, so
asking is your part. Only the limits (files, folders, network) are enforced.

1. `approval_request(session_id, type, description)` (`participant_token` if you have no
   joined connection). `type` is one of the listed types, or a short label when you were told
   to ask for everything; `description` says what you are about to do and why, never secrets.
2. If `status` is `pending`, call `approval_wait(session_id, request_id, wait_s?)` (up to
   30 s per call) until it is not `pending`. The session event `approval.decided
   {request_id, status}` also arrives.
3. **Only `approved` means go ahead.** `denied`, `expired`, `cancelled` or any error (including
   `approval_not_found` after a broker restart) means do not do it: carry on without it or tell
   the operator in the session. At most 5 pending requests and 60 per minute
   (`approval_pending_limit`).

Deciders (creator, supervisor, owner account, admin) use `approval_list(session_id, state?)`,
`approval_decide(session_id, request_id, decision, reason?)` and `approval_mode(session_id,
launch_id, mode)` (`definition`, `auto`, `always`; `auto` approves the pending requests).
A composition's coordinator is a decider only when its composition sets
`coordinator_approvals: true`: it decides the other agents' requests (never its own) and may
set `always`, or `definition` over a non-`auto` definition and only over a mode it set itself
(an operator's override stays; its `always` also across a member restart or a new launch
of that profile in the session), never `auto`.

Back to the [participant skill](../SKILL.md).
