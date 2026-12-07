"""REST routes for approvals (all under ``/v1/sessions/{sid}``).

- ``POST /approvals`` ``{type, description}``: the launched agent asks (its
  participant token); 201 with the request object.
- ``GET /approvals/{rid}?wait=0..30``: the requesting agent or a decider;
  long-polls while ``pending``.
- ``GET /approvals?state=pending|all``: a decider; ``{requests, agents}``.
- ``POST /approvals/{rid}/approve`` · ``/deny`` ``{reason?}``: a decider.
- ``PUT /launches/{launch_id}/approval-mode`` ``{mode}``: a decider; the
  agent entry.

Deciders: the creator token, a supervisor token, the owning account's token,
the admin token; the composition's coordinator when the composition sets
``coordinator_approvals``. The handlers only parse the request and call
``ApprovalManager``: the approval MCP tools call the same methods.
"""
from __future__ import annotations

import json
import math
import re
from typing import Any

from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from sessionweave.access import Principal, resolve_principal
from sessionweave.approvals import WAIT_MAX_S, ApprovalActor
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.http_api import _bearer, _deps, _error_response, _request_source_ip
from sessionweave.session import Session
from sessionweave.tools import ToolDeps

_WAIT_RE = re.compile(r"^[0-9]{1,3}(\.[0-9]{1,3})?$")
_BODY_MAX = 16 * 1024


def _invalid(message: str) -> ToolError:
    return ToolError(ErrorCode.APPROVAL_INVALID, message)


async def _principal(
    deps: ToolDeps, sid: str, token: str | None, source_ip: str
) -> tuple[Session, Principal]:
    sess = await deps.registry.get_or_raise(sid)
    principal = await resolve_principal(deps, sid, token, source_ip=source_ip)
    return sess, principal


async def approval_actor_for_token(
    deps: ToolDeps, sid: str, token: str | None, *, source_ip: str = ""
) -> tuple[Session, ApprovalActor]:
    """The session and the decider ``token`` is (``approval_forbidden`` for
    any other session credential)."""
    sess, principal = await _principal(deps, sid, token, source_ip)
    return sess, deps.approvals.actor(sess, principal)


async def approval_actor(request: Request, sess: Session) -> ApprovalActor:
    """The decider of an HTTP request on ``sess``."""
    deps = _deps(request)
    principal = await resolve_principal(
        deps, sess.session_id, _bearer(request), source_ip=_request_source_ip(request))
    return deps.approvals.actor(sess, principal)


async def _json(request: Request, allowed: tuple[str, ...]) -> dict[str, Any]:
    raw = await request.body()
    if len(raw) > _BODY_MAX:
        raise _invalid("the body is too large")
    if not raw:
        body: Any = {}
    else:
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


def wait_param(raw: str | None) -> float:
    """``wait`` (seconds, 0..30) from a query string."""
    if raw in (None, ""):
        return 0.0
    assert raw is not None
    if not _WAIT_RE.fullmatch(raw):
        raise _invalid("wait must be a number of seconds from 0 to 30")
    wait = float(raw)
    if not (math.isfinite(wait) and wait <= WAIT_MAX_S):
        raise _invalid("wait must be a number of seconds from 0 to 30")
    return wait


def _handler(fn: Any) -> Any:
    async def route(request: Request) -> Response:
        try:
            return await fn(request, _deps(request))  # type: ignore[no-any-return]
        except ToolError as exc:
            return _error_response(exc)

    return route


async def _request(request: Request, deps: ToolDeps) -> Response:
    sess, principal = await _principal(
        deps, request.path_params["sid"], _bearer(request), _request_source_ip(request))
    body = await _json(request, ("type", "description"))
    out = await deps.approvals.request(
        # validated by the manager
        sess, principal, type=body.get("type", ""), description=body.get("description", ""),
    )
    return JSONResponse(out, status_code=201)


async def _get(request: Request, deps: ToolDeps) -> Response:
    wait = wait_param(request.query_params.get("wait"))
    sess, principal = await _principal(
        deps, request.path_params["sid"], _bearer(request), _request_source_ip(request))
    out = await deps.approvals.wait(sess, principal, request.path_params["rid"], wait)
    return JSONResponse(out)


async def _list(request: Request, deps: ToolDeps) -> Response:
    state = request.query_params.get("state") or "pending"
    sess, _actor = await approval_actor_for_token(
        deps, request.path_params["sid"], _bearer(request),
        source_ip=_request_source_ip(request))
    return JSONResponse(deps.approvals.list(sess, state=state))


def _decide(decision: str) -> Any:
    async def handler(request: Request, deps: ToolDeps) -> Response:
        sess, actor = await approval_actor_for_token(
            deps, request.path_params["sid"], _bearer(request),
            source_ip=_request_source_ip(request))
        body = await _json(request, ("reason",))
        out = await deps.approvals.decide(
            sess, actor, request.path_params["rid"], decision, body.get("reason"))
        return JSONResponse(out)

    return handler


async def _set_mode(request: Request, deps: ToolDeps) -> Response:
    sess, actor = await approval_actor_for_token(
        deps, request.path_params["sid"], _bearer(request),
        source_ip=_request_source_ip(request))
    body = await _json(request, ("mode",))
    out = await deps.approvals.set_mode(
        sess, actor, request.path_params["launch_id"], body.get("mode", ""))  # validated there
    return JSONResponse(out)


def routes() -> list[Route]:
    base = "/v1/sessions/{sid}"
    return [
        Route(f"{base}/approvals", _handler(_request), methods=["POST"]),
        Route(f"{base}/approvals", _handler(_list), methods=["GET"]),
        Route(f"{base}/approvals/{{rid}}", _handler(_get), methods=["GET"]),
        Route(f"{base}/approvals/{{rid}}/approve", _handler(_decide("approve")),
              methods=["POST"]),
        Route(f"{base}/approvals/{{rid}}/deny", _handler(_decide("deny")), methods=["POST"]),
        Route(f"{base}/launches/{{launch_id}}/approval-mode", _handler(_set_mode),
              methods=["PUT"]),
    ]


__all__ = ["approval_actor", "approval_actor_for_token", "routes", "wait_param"]
