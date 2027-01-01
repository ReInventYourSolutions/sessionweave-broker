from __future__ import annotations

import argparse
import os
from typing import Any

import uvicorn
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from sessionweave.access_log_filter import install_uvicorn_log_filters
from sessionweave.logging_setup import setup_file_logging
from sessionweave.proxy_trust import PeerTrustMiddleware
from sessionweave.server import build_app


def cli() -> None:
    parser = argparse.ArgumentParser(prog="sessionweave")
    parser.add_argument("--host", default=os.environ.get("SW_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("SW_PORT", "8765")))
    parser.add_argument(
        "--forwarded-allow-ips",
        default=os.environ.get("SW_FORWARDED_ALLOW_IPS", "127.0.0.1"),
        help=(
            "Comma-separated CIDRs/IPs whose X-Forwarded-* and Host headers "
            "uvicorn will trust. Behind a reverse proxy / TLS terminator, set this "
            "to the proxy's exact address (e.g. '172.28.0.10,127.0.0.1'), never a "
            "Docker network or bridge. A bridge gateway only when it is the address "
            "a proxy on the host has and nobody else can reach the broker's port. "
            "Default: 127.0.0.1."
        ),
    )
    parser.add_argument(
        "--persistence-db-path",
        default=None,
        help=(
            "Override SW_PERSISTENCE_DB_PATH. Use an empty string to disable "
            "persistence. When unset, falls back to the env var, which is unset "
            "by default (persistence disabled, in-memory only). Example: "
            "data/sessionweave.db."
        ),
    )
    parser.add_argument(
        "--log-file",
        default=None,
        help=(
            "Path of the rotating log file. Overrides SW_LOG_FILE. Pass an "
            "empty string to disable file logging. Default: "
            "~/.sessionweave/logs/broker.log"
        ),
    )
    args = parser.parse_args()
    setup_file_logging(
        "broker",
        default_path=os.path.expanduser("~/.sessionweave/logs/broker.log"),
        log_file=args.log_file,
        console=True,
    )
    install_uvicorn_log_filters()
    if args.persistence_db_path is not None:
        os.environ["SW_PERSISTENCE_DB_PATH"] = args.persistence_db_path
    # build_app() reads it too: it refuses some values.
    allow = os.environ["SW_FORWARDED_ALLOW_IPS"] = args.forwarded_allow_ips
    # uvicorn's proxy_headers, installed by hand so that the direct peer is
    # recorded before the forwarded headers replace it.
    broker: Any = build_app()  # uvicorn's ASGI types are narrower than Starlette's
    app = PeerTrustMiddleware(ProxyHeadersMiddleware(broker, trusted_hosts=allow), allow)
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        log_level="info",
        log_config=None,
        proxy_headers=False,
    )


if __name__ == "__main__":
    cli()
