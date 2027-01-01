-- Values the broker creates once and keeps (its id, so a saved login link still
-- names the same broker after a restart).
CREATE TABLE broker_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
