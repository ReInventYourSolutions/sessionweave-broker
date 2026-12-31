"""REST routes of the device login (see ``device_logins.py``).

The machine's two routes take no credential and refuse web pages; lookup,
approve and deny take an approver's (the relay admin token or a ``remote_owner``
account token); the list is the admin's. Codes travel in bodies only. Every
answer is ``no-store`` and every error carries a broker code: the setup command
takes one without a code as coming from something else.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from sessionweave.access import admin_matches
from sessionweave.account_events import Origin
from sessionweave.accounts_api import _require_admin, self_auth
from sessionweave.device_logins import Approver
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.http_api import (
    _bearer,
    _deps,
    _error_response,
    _request_source_ip,
    origin_from_request,
)
from sessionweave.proxy_trust import may_auto_approve
from sessionweave.tools import ToolDeps

logger = logging.getLogger(__name__)

_BODY_MAX = 4096


def _invalid(message: str) -> ToolError:
    return ToolError(ErrorCode.INVALID_REQUEST, message)


async def _body(request: Request) -> dict[str, Any]:
    """The JSON object sent (empty body: ``{}``). Errors never echo the input."""
    raw = bytearray()
    async for chunk in request.stream():
        raw += chunk
        if len(raw) > _BODY_MAX:
            raise ToolError(
                ErrorCode.PAYLOAD_TOO_LARGE, f"request body exceeds {_BODY_MAX} bytes")
    if not raw:
        return {}
    try:
        body = json.loads(bytes(raw))
    except (ValueError, RecursionError):
        body = None
    if not isinstance(body, dict):
        raise _invalid("the body must be a JSON object")
    return body


def _str(body: dict[str, Any], key: str) -> str:
    value = body.get(key)
    if not isinstance(value, str):
        raise _invalid(f"{key} is required and must be a string")
    return value


def _opt_str(body: dict[str, Any], key: str) -> str | None:
    return None if body.get(key) is None else _str(body, key)


async def approver_of(deps: ToolDeps, token: str | None, origin: Origin) -> Approver:
    """The admin, or the owner of a ``remote_owner`` account token; else raise."""
    if token and admin_matches(token, deps.admin_token):
        return Approver("admin", None)
    auth = await self_auth(deps, token, origin)
    assert auth.account is not None
    if not auth.remote_owner:
        raise ToolError(
            ErrorCode.PERMISSION_FORBIDDEN,
            "only the Cockpit's token (remote_owner) or the relay admin can approve a machine")
    return Approver("owner", auth.account.account_id, auth.token_id)


async def _decision(request: Request, deps: ToolDeps) -> tuple[Approver, dict[str, Any]]:
    """The approver and the body. The whole body first: a token revoked while
    it was arriving must decide nothing."""
    _require_accounts(deps)
    body = await _body(request)
    return await approver_of(deps, _bearer(request), origin_from_request(request)), body


def _refuse_web_pages(request: Request) -> None:
    """Else any site could have its visitor's browser start a login and read the code."""
    if "origin" in request.headers or "sec-fetch-site" in request.headers:
        raise ToolError(
            ErrorCode.PERMISSION_FORBIDDEN,
            "this call is for a program on the machine, not for a web page")


def _require_accounts(deps: ToolDeps) -> None:
    if deps.accounts is None:
        raise ToolError(ErrorCode.ACCOUNTS_UNAVAILABLE, "accounts are not enabled on this relay")


async def _start(request: Request, deps: ToolDeps) -> Response:
    _refuse_web_pages(request)
    _require_accounts(deps)
    allowed = may_auto_approve(request.scope, deps.device_login_settings.auto_networks)
    out = await deps.device_logins.start(
        await _body(request), ip=_request_source_ip(request), auto_allowed=allowed)
    return JSONResponse(out, status_code=201)


async def _collect(request: Request, deps: ToolDeps) -> Response:
    _refuse_web_pages(request)
    _require_accounts(deps)
    device_code = _str(await _body(request), "device_code")
    return JSONResponse(
        await deps.device_logins.collect(device_code, ip=_request_source_ip(request)))


async def _lookup(request: Request, deps: ToolDeps) -> Response:
    approver, body = await _decision(request, deps)
    return JSONResponse(deps.device_logins.lookup(_str(body, "user_code"), approver))


async def _approve(request: Request, deps: ToolDeps) -> Response:
    approver, body = await _decision(request, deps)
    return JSONResponse(await deps.device_logins.approve(
        _str(body, "user_code"), approver, account_id=_opt_str(body, "account_id"),
        label=_opt_str(body, "label"), ip=_request_source_ip(request)))


async def _deny(request: Request, deps: ToolDeps) -> Response:
    approver, body = await _decision(request, deps)
    return JSONResponse(deps.device_logins.deny(_str(body, "user_code"), approver))


async def _list(request: Request, deps: ToolDeps) -> Response:
    _require_accounts(deps)
    if (denied := _require_admin(request, deps)) is not None:
        return denied
    return JSONResponse({"requests": deps.device_logins.list_pending()})


def _handler(fn: Callable[[Request, ToolDeps], Awaitable[Response]]) -> Any:
    async def route(request: Request) -> Response:
        try:
            response = await fn(request, _deps(request))
        except ToolError as exc:
            response = _error_response(exc)
        except ClientDisconnect:
            logger.debug("device login: the client went away while sending")
            response = _error_response(_invalid("the body was not received"))
        except Exception:
            logger.exception("device login request failed")
            response = _error_response(ToolError(
                ErrorCode.PERSISTENCE_FAILED,
                "the broker could not handle the request; try again"))
        response.headers["Cache-Control"] = "no-store"
        return response

    return route


def routes() -> list[Route]:
    base = "/v1/device-logins"
    return [
        Route(base, _handler(_start), methods=["POST"]),
        Route(base, _handler(_list), methods=["GET"]),
        Route(f"{base}/token", _handler(_collect), methods=["POST"]),
        Route(f"{base}/lookup", _handler(_lookup), methods=["POST"]),
        Route(f"{base}/approve", _handler(_approve), methods=["POST"]),
        Route(f"{base}/deny", _handler(_deny), methods=["POST"]),
    ]


__all__ = ["approver_of", "routes"]
