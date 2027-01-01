from __future__ import annotations

import asyncio
import contextlib
import os
import re
import socket
import subprocess
import sys
import tempfile
from collections.abc import AsyncIterator
from typing import IO

import httpx


def _free_port() -> int:
    with contextlib.closing(socket.socket()) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


_LISTENING = re.compile(rb"Uvicorn running on http://127\.0\.0\.1:(\d+)")


def listening_port(log: IO[bytes]) -> int | None:
    """The port a relay started with port 0 says it listens on, if it already has.

    ``pread``: the relay shares the file's offset, so seeking would move where
    it writes next."""
    fd = log.fileno()
    found = _LISTENING.search(os.pread(fd, os.fstat(fd).st_size, 0))
    return None if found is None else int(found.group(1))


def _read(log: IO[bytes]) -> bytes:
    log.seek(0)
    return log.read()


@contextlib.asynccontextmanager
async def relay_subprocess(
    env_overrides: dict[str, str] | None = None,
    persistence_db_path: str | None = None,
) -> AsyncIterator[str]:
    """Spawn the relay as a subprocess on a free port and yield its base URL.

    The relay binds port 0 and the port is read from its log: a port picked
    here could be taken before the relay binds it, and then another process
    would answer the health check."""
    # Keep the test relay's file logging off (tests don't read it).
    env = {**os.environ, "SW_PORT": "0", "SW_HOST": "127.0.0.1", "SW_LOG_FILE": ""}
    if persistence_db_path is not None:
        env["SW_PERSISTENCE_DB_PATH"] = persistence_db_path
    if env_overrides:
        env.update(env_overrides)
    # Capture the relay's stdout/stderr to temp FILES, not PIPEs. A PIPE has a
    # fixed (~64KB) OS buffer; if it fills (the relay access-logs every request,
    # and stress tests like test_buffer_race emit thousands of lines) and nothing
    # drains it, the relay's logging write() blocks, freezing its event loop and
    # hanging all requests → ReadTimeout. Files have no such limit.
    out_f = tempfile.TemporaryFile()
    err_f = tempfile.TemporaryFile()
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "sessionweave.main",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
        ],
        env=env,
        stdout=out_f,
        stderr=err_f,
    )
    base = ""
    try:
        # Wait for /healthz to come up. Generous cap (~30s): the relay
        # subprocess imports a heavy dependency tree (starlette/uvicorn/mcp/
        # aiosqlite) and binds a port before it's healthy; on a loaded CI box
        # (the full integration suite spawns many relays in parallel) a 5s cap
        # spuriously trips "relay did not become healthy". The loop returns the
        # instant /healthz answers 200, so a high cap costs nothing in the
        # common case — it only adds patience under load.
        for _ in range(150):
            port = listening_port(err_f)
            if port is not None:
                base = f"http://127.0.0.1:{port}"
                try:
                    async with httpx.AsyncClient(timeout=1) as c:
                        r = await c.get(f"{base}/healthz")
                        if r.status_code == 200:
                            break
                except Exception:
                    pass
            if proc.poll() is not None:
                raise RuntimeError(f"relay exited. stderr={_read(err_f)!r}")
            await asyncio.sleep(0.2)
        else:
            proc.terminate()
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=2)
            raise RuntimeError(
                f"relay did not become healthy. "
                f"stdout={_read(out_f)!r} stderr={_read(err_f)!r}"
            )
        yield base
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        out_f.close()
        err_f.close()
