-- Compositions: a composed session's definition (title, coordinator, team,
-- goal, expected result, end condition) and its lifecycle state. owner is the
-- owner account id, or '' for open mode. Only metadata of the coordinator's
-- report is kept (report_json: seq, size, sha256, machine, launch): the report
-- text stays on the coordinator's machine. No column ever holds report,
-- question, answer, alert or order text.
CREATE TABLE compositions (
    composition_id       TEXT PRIMARY KEY,
    owner                TEXT NOT NULL,
    session_id           TEXT NOT NULL,
    creator_token_hash   BLOB NOT NULL,
    definition_json      TEXT NOT NULL,
    state                TEXT NOT NULL,
    version              INTEGER NOT NULL,
    started_at           INTEGER NOT NULL,
    time_limit_at        INTEGER,
    warned_at            INTEGER,
    ended_at             INTEGER,
    ended_reason         TEXT,
    coordinator_json     TEXT NOT NULL,
    report_json          TEXT,
    definition_revision  INTEGER NOT NULL DEFAULT 1,
    paused_by            TEXT,
    paused_at            INTEGER,
    paused_total_ms      INTEGER NOT NULL DEFAULT 0,
    extensions_used      INTEGER NOT NULL DEFAULT 0,
    closing_at           INTEGER,
    updated_at           INTEGER NOT NULL
) STRICT;

CREATE INDEX compositions_owner_started ON compositions (owner, started_at);
CREATE INDEX compositions_state ON compositions (state);
CREATE INDEX compositions_session ON compositions (session_id);

-- Audit of the interventions on a composition: who, what kind, and ids and
-- numbers only (data_json), never message text.
CREATE TABLE composition_changes (
    composition_id  TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    at              INTEGER NOT NULL,
    by              TEXT NOT NULL,
    kind            TEXT NOT NULL,
    data_json       TEXT NOT NULL,
    PRIMARY KEY (composition_id, seq)
) STRICT;
