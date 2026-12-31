from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import tempfile

import httpx
import pytest

from tests.integration.harness import listening_port


@pytest.mark.integration
@pytest.mark.asyncio
async def test_sigterm_exits_cleanly() -> None:
    env = {**os.environ, "SW_HOST": "127.0.0.1", "SW_PORT": "0"}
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
        stdout=subprocess.DEVNULL,
        stderr=err_f,
    )
    try:
        for _ in range(50):
            port = listening_port(err_f)
            if port is not None:
                try:
                    async with httpx.AsyncClient(timeout=1) as c:
                        r = await c.get(f"http://127.0.0.1:{port}/healthz")
                        if r.status_code == 200:
                            break
                except Exception:
                    pass
            await asyncio.sleep(0.1)
        else:
            err_f.seek(0)
            raise RuntimeError(f"relay did not become healthy. stderr={err_f.read()!r}")

        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=10)
        # uvicorn runs lifespan shutdown on SIGTERM, then re-raises the
        # signal so the OS-level exit code is -SIGTERM. Treat both that
        # and a clean ``sys.exit(0)`` as graceful termination.
        err_f.seek(0)
        stderr_tail = err_f.read()
        assert rc in (0, -signal.SIGTERM), (
            f"unexpected exit code {rc}. stderr={stderr_tail!r}"
        )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        err_f.close()
