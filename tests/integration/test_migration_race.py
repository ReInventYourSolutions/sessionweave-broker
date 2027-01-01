"""Two brokers upgrading one database at the same time, and a start that fails."""
from __future__ import annotations

import contextlib
import os
import sqlite3
import subprocess
import sys
import time
from importlib import resources
from pathlib import Path

import pytest

from tests.integration.harness import _free_port

pytestmark = pytest.mark.integration

# Imports first, then wait for the word, so both reach the database together.
CHILD = """
import asyncio, sys
from sessionweave.persistence import PersistenceStore

async def main():
    store = PersistenceStore(sys.argv[1])
    await store.init(pool_size=1)
    await store.close()

print("ready", flush=True)
sys.stdin.readline()
asyncio.run(main())
"""


def _database_at_version_10(path: Path) -> None:
    files = sorted(
        f.name for f in resources.files("sessionweave.persistence_migrations").iterdir()
        if f.name.endswith(".sql")
    )
    with contextlib.closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("PRAGMA journal_mode = WAL")
        db.execute(
            "CREATE TABLE _migrations (version INTEGER PRIMARY KEY,"
            " applied_at INTEGER NOT NULL) STRICT"
        )
        for name in files:
            version = int(name.split("_", 1)[0])
            if version > 10:
                continue
            pkg = resources.files("sessionweave.persistence_migrations")
            db.executescript((pkg / name).read_text(encoding="utf-8"))
            db.execute("INSERT INTO _migrations VALUES (?, 0)", (version,))


def test_two_processes_upgrade_together(tmp_path: Path) -> None:
    for attempt in range(8):
        path = tmp_path / f"v10-{attempt}.db"
        _database_at_version_10(path)
        children = [
            subprocess.Popen(
                [sys.executable, "-c", CHILD, str(path)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            for _ in range(2)
        ]
        try:
            for child in children:
                assert child.stdout is not None and child.stdout.readline() == "ready\n"
            for child in children:
                assert child.stdin is not None
                child.stdin.write("go\n")
                child.stdin.flush()
            for child in children:
                _, err = child.communicate(timeout=30)
                assert child.returncode == 0, f"attempt {attempt}: {err}"
        finally:
            for child in children:
                child.kill()
        with contextlib.closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT count(*), max(version) FROM _migrations").fetchone() == (12, 12)


@pytest.mark.parametrize("recorded", [False, True], ids=["in a migration", "after them"])
def test_a_failed_start_exits(tmp_path: Path, recorded: bool) -> None:
    path = tmp_path / "broken.db"
    _database_at_version_10(path)
    with contextlib.closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("CREATE TABLE broker_meta (other TEXT)")  # not the table of 011
        if recorded:  # 011 counts as applied: reading the broker id fails instead
            db.execute("INSERT INTO _migrations VALUES (11, 0)")
    env = {**os.environ, "SW_PERSISTENCE_DB_PATH": str(path), "SW_LOG_FILE": ""}
    proc = subprocess.Popen(
        [sys.executable, "-m", "sessionweave.main", "--host", "127.0.0.1",
         "--port", str(_free_port())],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 30
        while proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.2)
        assert proc.poll() not in (None, 0), "the broker stayed alive after a failed start"
    finally:
        proc.kill()
        proc.wait()
