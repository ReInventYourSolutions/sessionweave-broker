# Development notes

Working on the broker itself. Running and operating it is in the
[guide](guide/README.md); releasing is in [`RELEASING.md`](../RELEASING.md).

## Set up and check

The broker needs Python 3.12.

```bash
pip install -e '.[dev]'
ruff check . && mypy . && pytest -q -m "not fuzz"
```

Test layers:

- `tests/unit`: module-level unit tests (sync and async).
- `tests/integration`: drive the broker through a subprocess and an MCP Streamable HTTP
  client (`@pytest.mark.integration`).
- `tests/property`: Hypothesis `RuleBasedStateMachine` invariants for buffer caps, roster
  consistency and tracker targets (`@pytest.mark.property`).
- `tests/fuzz`: concurrency stress, run nightly (`@pytest.mark.fuzz`).
- `tests/e2e`: end-to-end tests with a real browser (Playwright, `@pytest.mark.e2e`).

`docs/guide/README.md` §17 (MCP tools reference) is generated from the tool catalogue:
`tests/unit/test_guide_mcp_reference.py` fails when it is stale and tells you how to
regenerate it.

Graceful shutdown: SIGTERM runs the lifespan shutdown, broadcasts `session.ended` to live
participants and exits. uvicorn re-raises the captured signal, so the OS-level exit code is
`-SIGTERM` rather than `0`; that is expected.

## Architecture

The session core is four in-process modules with no external services:

- **Session registry** (`registry.py`): owns `session_id → Session` and runs the idle-TTL
  housekeeping loop.
- **Session state** (`session.py`): per-session participants, in-flight commands,
  notification buffers, and the lock that serialises writes.
- **Connection manager** (`connections.py`): maps `(session_id, participant_id)` to a
  `ConnectionHandle`. The MCP-specific adapter is `mcp_adapter.py`.
- **Dispatcher** (`dispatcher.py`): resolves a `session_send` request into a recipient
  list from the dispatch mode, the target filter and presence.

The HTTP surface (Starlette) and the MCP tool wiring live in `server.py`, `http_api.py`
and `tools.py`; Prometheus instrumentation in `metrics.py`. Sessions are in memory unless
created with `persistence`, which stores them in SQLite (`persistence.py`,
`SW_PERSISTENCE_DB_PATH`); accounts, launchers, machines and composed sessions have their
own modules (`accounts*.py`, `launch*.py`, `machines*.py`, `composition*.py`).

## Origins and roadmap

The broker started as sub-project #1 of a staged plan; each sub-project had its own design
spec and implementation plan under `docs/superpowers/specs/` in the archived monorepo
(`ReInventYourSolutions/SessionWeave`, private), starting with
`2026-05-06-mcp-core-session-relay-design.md`. That first spec covered MCP only; later
additions (REST surface, WebSocket events, exit feedback, heap-driven eviction,
disconnect recovery) extended it without breaking compatibility.

1. **MCP core + session relay**: anonymous, transient sessions. Implemented and deployed
   at `broker.sessionweave.com`.
2. **Session persistence**: DB-backed sessions, participants, messages (now available as
   opt-in `persistence`, guide §5.5).
3. **User accounts + auth**: bind sessions to an account and gate premium services
   (account mode, guide §7; the scoped session tokens remain).
4. **Web dashboard**: read-only over the user's sessions, then management (now the
   separate Cockpit project).
5. **Persistent shared context**: the first registered-only service.
6. **Additional services**: storage, analysis tools and so on, added on demand.
