"""CORS configuration for the relay.

Default is wildcard. Safe because the relay's auth model is bearer-only
on every request — no cookies, ``allow_credentials`` is always False.
Operators of private deployments who want to restrict can set
``SW_CORS_ORIGINS`` to an explicit comma-separated list.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.types import Receive, Scope, Send

_DEFAULT_ORIGINS = ["*"]
_ALLOW_METHODS = ["GET", "POST", "DELETE", "PATCH", "OPTIONS"]
_ALLOW_HEADERS = ["authorization", "content-type"]
# Routes that refuse web pages: their POST is never allowed by a preflight.
_PROGRAM_ONLY = frozenset({"/v1/device-logins", "/v1/device-logins/token"})


class _CORS(CORSMiddleware):
    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] == "http"
            and scope["method"] == "OPTIONS"
            and scope["path"] in _PROGRAM_ONLY
            and (b"access-control-request-method", b"GET") not in scope["headers"]
        ):
            await self.app(scope, receive, send)
            return
        await super().__call__(scope, receive, send)


@dataclass(frozen=True)
class CORSConfig:
    allow_origins: list[str]
    allow_credentials: bool = False

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> CORSConfig:
        raw = (env.get("SW_CORS_ORIGINS") or "").strip()
        if not raw:
            return cls(allow_origins=list(_DEFAULT_ORIGINS))
        origins = [piece.strip() for piece in raw.split(",") if piece.strip()]
        if not origins:
            return cls(allow_origins=list(_DEFAULT_ORIGINS))
        return cls(allow_origins=origins)

    def as_middleware(self) -> Middleware:
        return Middleware(
            _CORS,
            allow_origins=self.allow_origins,
            allow_credentials=self.allow_credentials,
            allow_methods=_ALLOW_METHODS,
            allow_headers=_ALLOW_HEADERS,
        )
