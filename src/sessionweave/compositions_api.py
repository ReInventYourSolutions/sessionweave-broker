"""REST routes for compositions (composed sessions).

``POST /v1/compositions`` takes the session-creation credential (as
``POST /v1/sessions``). ``GET /v1/compositions/{cid}`` takes the creator
token, the owner's account token, the admin token or the coordinator's
participant token (no credential on an open-mode composition: LAN trust);
``?wait=0..30&since=<version>`` long-polls. ``GET /v1/me/compositions`` lists
the caller account's compositions; ``GET /v1/compositions`` lists the
open-mode ones (403 in account mode).

The handlers only parse the request and call ``CompositionManager``: the
composition MCP tools call the same methods.
"""
from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any

from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from sessionweave import composition_actions as actions
from sessionweave.accounts_api import _body, self_account
from sessionweave.definitions import DefinitionError, coordinator_template
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.http_api import _bearer, _deps, _error_response, origin_from_request
from sessionweave.launchers import OPEN_OWNER
from sessionweave.tools import ToolDeps, check_creation_credential

_INT_RE = re.compile(r"^[0-9]{1,15}$")
_NUM_RE = re.compile(r"^[0-9]{1,3}(\.[0-9]{1,3})?$")


def _bad(message: str) -> ToolError:
    return ToolError(ErrorCode.INVALID_REQUEST, message)


def wait_params(params: Mapping[str, str]) -> tuple[float, int | None]:
    """``wait`` (seconds, 0..30) and ``since`` (a version) from a query string."""
    raw_wait, raw_since = params.get("wait"), params.get("since")
    wait = 0.0
    if raw_wait not in (None, ""):
        assert raw_wait is not None
        if not _NUM_RE.fullmatch(raw_wait):
            raise _bad("wait must be a number of seconds from 0 to 30")
        wait = float(raw_wait)
        if not (math.isfinite(wait) and wait <= 30):
            raise _bad("wait must be a number of seconds from 0 to 30")
    since: int | None = None
    if raw_since not in (None, ""):
        assert raw_since is not None
        if not _INT_RE.fullmatch(raw_since):
            raise _bad("since must be a non-negative integer (a composition version)")
        since = int(raw_since)
    return wait, since


def _state(params: Mapping[str, str]) -> str:
    return params.get("state") or "live"


async def account_owner(deps: ToolDeps, token: str | None, request: Request) -> str:
    """The caller account's id (``/v1/me/compositions``)."""
    deps.compositions._require_store()
    return (await self_account(deps, token, origin_from_request(request))).account_id


def open_owner(deps: ToolDeps) -> str:
    deps.compositions._require_store()
    if deps.session_creation == "account":
        raise ToolError(
            ErrorCode.PERMISSION_DENIED,
            "this broker is in account mode: use /v1/me/compositions with your account token",
        )
    return OPEN_OWNER


def _handler(fn: Any) -> Any:
    async def route(request: Request) -> Response:
        try:
            return await fn(request, _deps(request))  # type: ignore[no-any-return]
        except ToolError as exc:
            return _error_response(exc)

    return route


async def _start(request: Request, deps: ToolDeps) -> Response:
    deps.compositions._require_store()  # 503 before the credential and the body
    bearer = _bearer(request)
    origin = origin_from_request(request)
    await check_creation_credential(deps, bearer, origin.ip, origin=origin)
    body = await _body(request)
    out = await deps.compositions.start(
        body, bearer=bearer, origin=origin,
        public_base_url=getattr(request.app.state, "public_base_url", None),
        broker_url=getattr(request.app.state, "public_base_url", None),
    )
    return JSONResponse(out, status_code=201)


async def _get(request: Request, deps: ToolDeps) -> Response:
    wait, since = wait_params(request.query_params)
    return JSONResponse(await deps.compositions.get(
        str(request.path_params["cid"]), _bearer(request), origin_from_request(request),
        wait=wait, since=since,
    ))


async def _list_mine(request: Request, deps: ToolDeps) -> Response:
    owner = await account_owner(deps, _bearer(request), request)
    return JSONResponse(await deps.compositions.list(owner, _state(request.query_params)))


async def _list_open(request: Request, deps: ToolDeps) -> Response:
    owner = open_owner(deps)
    return JSONResponse(await deps.compositions.list(
        owner, _state(request.query_params), role="open"))


def _only(body: dict[str, Any], allowed: tuple[str, ...]) -> None:
    if any(k not in allowed for k in body):
        raise _bad(f"unknown keys in the body; allowed: {', '.join(allowed) or 'none'}")


def report_body(body: dict[str, Any]) -> tuple[str, bool, bool]:
    """``session_id``, ``partial`` and ``finish`` of a report delivery body."""
    _only(body, ("session_id", "partial", "finish"))
    sid = body.get("session_id")
    partial, finish = body.get("partial", False), body.get("finish", False)
    if not isinstance(sid, str) or not sid:
        raise _bad("session_id is required")
    if not isinstance(partial, bool) or not isinstance(finish, bool):
        raise _bad("partial and finish must be booleans")
    return sid, partial, finish


async def _deliver(request: Request, deps: ToolDeps) -> Response:
    deps.compositions._require_store()
    sid, partial, finish = report_body(await _body(request))
    return JSONResponse(await deps.compositions.deliver_report(
        str(request.path_params["cid"]), sid, _bearer(request), partial=partial,
        origin=origin_from_request(request), finish=finish,
    ))


async def _close(request: Request, deps: ToolDeps) -> Response:
    deps.compositions._require_store()
    body = await _body(request)
    _only(body, ("grace_s",))
    return JSONResponse(await deps.compositions.close(
        str(request.path_params["cid"]), _bearer(request), origin_from_request(request),
        grace_s=body.get("grace_s")))


async def _report(request: Request, deps: ToolDeps) -> Response:
    body = await deps.compositions.read_report(
        str(request.path_params["cid"]), _bearer(request), origin_from_request(request))
    m = body.meta
    # The exact bytes the sha256 header describes (never re-encoded).
    return Response(body.data, media_type="text/markdown; charset=utf-8",
                    headers={"X-Report-Seq": str(m.seq), "X-Report-Sha256": m.sha256,
                             "X-Report-Partial": "true" if m.partial else "false",
                             "Cache-Control": "no-store"})


def template(name: str, workdir: str | None, runtime: str | None,
             model: str | None, run_as: str | None = None) -> dict[str, Any]:
    """A definition template (``coordinator``), shared by REST and MCP."""
    if name != "coordinator":
        raise _bad("the only template is coordinator")
    try:
        return {"definition": coordinator_template(
            workdir=workdir or "", runtime=runtime or "claude", model=model or None,
            run_as=run_as or None)}
    except DefinitionError as exc:
        raise ToolError(exc.code, str(exc)) from exc


async def _template(request: Request, deps: ToolDeps) -> Response:
    del deps
    q = request.query_params
    return JSONResponse(template("coordinator", q.get("workdir"), q.get("runtime"),
                                 q.get("model"), q.get("run_as")))


def _cid(request: Request) -> str:
    return str(request.path_params["cid"])


def _lid(request: Request) -> str:
    return str(request.path_params["launch_id"])


async def _member_stop(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("reason",))
    return JSONResponse(await actions.member_stop(
        deps.compositions, _cid(request), _lid(request), _bearer(request),
        origin_from_request(request), reason=body.get("reason")))


async def _member_restart(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("task",))
    return JSONResponse(await actions.member_restart(
        deps.compositions, _cid(request), _lid(request), _bearer(request),
        origin_from_request(request), task=body.get("task")))


async def _member_replace(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("launcher_key", "profile_id", "task"))
    return JSONResponse(await actions.member_replace(
        deps.compositions, _cid(request), _lid(request), _bearer(request),
        origin_from_request(request), launcher_key=body.get("launcher_key"),  # type: ignore[arg-type]
        profile_id=body.get("profile_id"), task=body.get("task")))  # type: ignore[arg-type]


async def _order(request: Request, deps: ToolDeps) -> Response:
    return JSONResponse(await actions.order(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request),
        await _body(request)))


async def _ask(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("text", "options", "timeout_s"))
    return JSONResponse(await actions.ask(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request),
        text=body.get("text"), options=body.get("options"),  # type: ignore[arg-type]
        timeout_s=body.get("timeout_s")))


async def _answer(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("answer", "option"))
    return JSONResponse(await actions.answer(
        deps.compositions, _cid(request), str(request.path_params["qid"]), _bearer(request),
        origin_from_request(request), answer=body.get("answer"), option=body.get("option")))


async def _alert(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("level", "text"))
    return JSONResponse(await actions.alert(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request),
        level=body.get("level"), text=body.get("text")))  # type: ignore[arg-type]


async def _extend(request: Request, deps: ToolDeps) -> Response:
    body = await _body(request)
    _only(body, ("add_s",))
    return JSONResponse(await actions.extend(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request),
        add_s=body.get("add_s")))  # type: ignore[arg-type]


async def _update(request: Request, deps: ToolDeps) -> Response:
    return JSONResponse(await actions.update(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request),
        await _body(request)))


async def _pause(request: Request, deps: ToolDeps) -> Response:
    _only(await _body(request), ())
    return JSONResponse(await actions.pause(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request)))


async def _resume(request: Request, deps: ToolDeps) -> Response:
    _only(await _body(request), ())
    return JSONResponse(await actions.resume(
        deps.compositions, _cid(request), _bearer(request), origin_from_request(request)))


def routes() -> list[Route]:
    return [
        Route("/v1/compositions", _handler(_start), methods=["POST"]),
        Route("/v1/compositions", _handler(_list_open), methods=["GET"]),
        Route("/v1/me/compositions", _handler(_list_mine), methods=["GET"]),
        Route("/v1/compositions/{cid}", _handler(_get), methods=["GET"]),
        Route("/v1/compositions/{cid}/report", _handler(_deliver), methods=["POST"]),
        Route("/v1/compositions/{cid}/close", _handler(_close), methods=["POST"]),
        Route("/v1/compositions/{cid}/report", _handler(_report), methods=["GET"]),
        Route("/v1/definition-templates/coordinator", _handler(_template), methods=["GET"]),
        Route("/v1/compositions/{cid}/members/{launch_id}/stop", _handler(_member_stop),
              methods=["POST"]),
        Route("/v1/compositions/{cid}/members/{launch_id}/restart",
              _handler(_member_restart), methods=["POST"]),
        Route("/v1/compositions/{cid}/members/{launch_id}/replace",
              _handler(_member_replace), methods=["POST"]),
        Route("/v1/compositions/{cid}/orders", _handler(_order), methods=["POST"]),
        Route("/v1/compositions/{cid}/questions", _handler(_ask), methods=["POST"]),
        Route("/v1/compositions/{cid}/questions/{qid}/answer", _handler(_answer),
              methods=["POST"]),
        Route("/v1/compositions/{cid}/alerts", _handler(_alert), methods=["POST"]),
        Route("/v1/compositions/{cid}/extend", _handler(_extend), methods=["POST"]),
        Route("/v1/compositions/{cid}", _handler(_update), methods=["PATCH"]),
        Route("/v1/compositions/{cid}/pause", _handler(_pause), methods=["POST"]),
        Route("/v1/compositions/{cid}/resume", _handler(_resume), methods=["POST"]),
    ]
