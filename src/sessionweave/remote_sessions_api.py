"""REST routes of remote sessions (see ``remote_sessions.py``).

Account-token routes (the owner's Cockpit, CLI, MCP tools): list, rename,
read the transcript, list permissions, send a message (origin ``cockpit``)
and answer a permission. Plugin routes (its participant token): register
(account token), post transcript entries, ask a permission, send a peer
message (``from`` = its own remote session ID) and end its remote session.
The handlers only parse the request and call ``RemoteSessionManager``.
"""
from __future__ import annotations

import json
import math
import re
from typing import Any

from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from sessionweave.accounts_api import self_auth
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.http_api import _bearer, _deps, _error_response, origin_from_request
from sessionweave.remote_sessions import WAIT_MAX_S, RemotePrincipal
from sessionweave.tools import ToolDeps

_BODY_MAX = 512 * 1024
_NUM_RE = re.compile(r"^[0-9]{1,3}(\.[0-9]{1,3})?$")
_INT_RE = re.compile(r"^[0-9]{1,15}$")


def _invalid(message: str) -> ToolError:
    return ToolError(ErrorCode.INVALID_REQUEST, message)


async def _json(request: Request, allowed: tuple[str, ...]) -> dict[str, Any]:
    raw = await request.body()
    if len(raw) > _BODY_MAX:
        raise _invalid("the body is too large")
    body: Any = {}
    if raw:
        try:
            body = json.loads(raw)
        except ValueError:
            raise _invalid("the body must be a JSON object") from None
    if not isinstance(body, dict):
        raise _invalid("the body must be a JSON object")
    unknown = [k for k in body if k not in allowed]
    if unknown:
        raise _invalid(f"unknown keys in the body; allowed: {', '.join(allowed)}")
    return body


def rsid_of(raw: Any) -> Any:
    """An ID as a person writes it: no leading @, lower case (like MCP and CLI)."""
    return raw.strip().removeprefix("@").lower() if isinstance(raw, str) else raw


def _rsid(request: Request) -> str:
    return str(rsid_of(request.path_params["rsid"]))


async def _account(request: Request, deps: ToolDeps) -> RemotePrincipal:
    auth = await self_auth(deps, _bearer(request), origin_from_request(request))
    assert auth.account is not None
    return RemotePrincipal(
        "account", auth.account.account_id, token_id=auth.token_id,
        remote_owner=auth.remote_owner)


async def _either(request: Request, deps: ToolDeps) -> RemotePrincipal:
    """A plugin (its participant token) or the owner account."""
    plugin = deps.remote_sessions.plugin_principal(_bearer(request))
    return plugin if plugin is not None else await _account(request, deps)


def _handler(fn: Any) -> Any:
    async def route(request: Request) -> Response:
        try:
            return await fn(request, _deps(request))  # type: ignore[no-any-return]
        except ToolError as exc:
            return _error_response(exc)

    return route


async def _register(request: Request, deps: ToolDeps) -> Response:
    principal = await _account(request, deps)
    body = await _json(request, (
        "name", "runtime", "agent_label", "machine", "inbound", "permissions",
        "reclaim_token"))
    return JSONResponse(
        await deps.remote_sessions.register(
            principal.account_id, body, token_id=principal.token_id), status_code=201)


async def _list(request: Request, deps: ToolDeps) -> Response:
    principal = await _account(request, deps)
    return JSONResponse({"remote_sessions": deps.remote_sessions.list_for(
        principal.account_id, principal)})


async def _rename(request: Request, deps: ToolDeps) -> Response:
    principal = await _account(request, deps)
    body = await _json(request, ("new_id",))
    return JSONResponse(await deps.remote_sessions.rename(
        principal, _rsid(request), body.get("new_id")))


async def _end(request: Request, deps: ToolDeps) -> Response:
    principal = await _either(request, deps)
    await deps.remote_sessions.end(
        principal, _rsid(request),
        reason=("ended_by_plugin" if principal.role == "plugin"
                else "ended_by_owner" if principal.remote_owner else "ended_by_agent"))
    return Response(status_code=204)


async def _post_transcript(request: Request, deps: ToolDeps) -> Response:
    plugin = deps.remote_sessions.plugin_principal(_bearer(request))
    if plugin is None:
        raise ToolError(ErrorCode.REMOTE_SESSION_NOT_FOUND, "no such remote session")
    body = await _json(request, ("entries",))
    seq = await deps.remote_sessions.append_transcript(
        _rsid(request), plugin, body.get("entries"))
    return JSONResponse({"seq": seq})


async def _get_transcript(request: Request, deps: ToolDeps) -> Response:
    after_raw = request.query_params.get("after") or "0"
    if not _INT_RE.fullmatch(after_raw):
        raise _invalid("after must be a non-negative integer")
    wait_raw = request.query_params.get("wait") or "0"
    wait = float(wait_raw) if _NUM_RE.fullmatch(wait_raw) else math.nan
    if not (math.isfinite(wait) and wait <= WAIT_MAX_S):
        raise _invalid("wait must be a number of seconds from 0 to 30")
    principal = await _account(request, deps)
    return JSONResponse(await deps.remote_sessions.transcript(
        _rsid(request), principal, int(after_raw), wait))


async def _send(request: Request, deps: ToolDeps) -> Response:
    principal = await _either(request, deps)
    body = await _json(request, ("text", "from"))
    out = await deps.remote_sessions.send(
        _rsid(request), principal=principal,
        origin="peer" if principal.role == "plugin" else "cockpit",
        from_rsid=rsid_of(body.get("from")), text=body.get("text"))
    return JSONResponse(out, status_code=202)


async def _ask(request: Request, deps: ToolDeps) -> Response:
    plugin = deps.remote_sessions.plugin_principal(_bearer(request))
    if plugin is None:
        raise ToolError(ErrorCode.REMOTE_SESSION_NOT_FOUND, "no such remote session")
    body = await _json(request, ("request_id", "tool", "summary"))
    out = await deps.remote_sessions.ask_permission(
        _rsid(request), plugin, body.get("request_id"), body.get("tool"),
        body.get("summary", ""))
    return JSONResponse(out, status_code=201)


async def _answer(request: Request, deps: ToolDeps) -> Response:
    principal = await _either(request, deps)
    body = await _json(request, ("decision", "source"))
    out = await deps.remote_sessions.answer_permission(
        _rsid(request), principal, request.path_params["request_id"],
        body.get("decision"), body.get("source"))
    return JSONResponse(out)


async def _permissions(request: Request, deps: ToolDeps) -> Response:
    principal = await _account(request, deps)
    return JSONResponse(deps.remote_sessions.list_permissions(
        _rsid(request), principal,
        request.query_params.get("state") or "pending"))


def routes() -> list[Route]:
    base = "/v1/remote-sessions"
    one = f"{base}/{{rsid}}"
    return [
        Route(base, _handler(_register), methods=["POST"]),
        Route("/v1/me/remote-sessions", _handler(_list), methods=["GET"]),
        Route(one, _handler(_rename), methods=["PATCH"]),
        Route(one, _handler(_end), methods=["DELETE"]),
        Route(f"{one}/transcript", _handler(_post_transcript), methods=["POST"]),
        Route(f"{one}/transcript", _handler(_get_transcript), methods=["GET"]),
        Route(f"{one}/messages", _handler(_send), methods=["POST"]),
        Route(f"{one}/permissions", _handler(_ask), methods=["POST"]),
        Route(f"{one}/permissions", _handler(_permissions), methods=["GET"]),
        Route(f"{one}/permissions/{{request_id}}/answer", _handler(_answer),
              methods=["POST"]),
    ]


__all__ = ["routes"]
