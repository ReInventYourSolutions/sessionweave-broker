"""The coordinator talks to the operator: questions, answers, alerts (RAM only)."""
from __future__ import annotations

import asyncio
import json
import secrets
from pathlib import Path

import pytest

from tests.integration.client import bearer
from tests.integration.composition_fixtures import code, get_comp
from tests.integration.test_composition_end import Run, running

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ENV = {"SW_COMPOSITION_MIN_QUESTION_S": "1"}


async def _ask(run: Run, **body: object) -> dict[str, object]:
    r = await run.c.post(f"/v1/compositions/{run.cid}/questions",
                         headers=bearer(run.coord_token), json=body)
    assert r.status_code == 200, r.text
    out: dict[str, object] = r.json()
    return out


async def test_question_answer_roundtrip_reaches_coordinator(tmp_path: Path) -> None:
    async with running(tmp_path, env=ENV) as run:
        q = await _ask(run, text="Restart the DB watcher?", options=["yes", "no"])
        assert str(q["question_id"]).startswith("q_") and q["expires_at"]
        comp = await get_comp(run.c, run.cid, run.creator)
        assert comp["questions"][0]["text"] == "Restart the DB watcher?"
        assert comp["questions"][0]["options"] == ["yes", "no"]
        # the coordinator sees it too
        assert (await get_comp(run.c, run.cid, run.coord_token))["questions"]
        r = await run.c.post(f"/v1/compositions/{run.cid}/questions/{q['question_id']}/answer",
                             headers=bearer(run.creator), json={"option": 0,
                                                                "answer": "yes, once"})
        assert r.status_code == 200, r.text
        assert r.json() == {"question_id": q["question_id"], "status": "answered"}
        evt = await run.wait_coord_event("composition.answer")
        assert evt["payload"] == {"composition_id": run.cid, "question_id": q["question_id"],
                                  "status": "answered", "answer": "yes, once", "option": 0}
        assert (await get_comp(run.c, run.cid, run.creator))["questions"] == []
        r = await run.c.post(f"/v1/compositions/{run.cid}/questions/{q['question_id']}/answer",
                             headers=bearer(run.creator), json={"option": 1})
        assert code(r) == (404, "question_not_found")
        kinds = [e["kind"] for e in await run.events()]
        assert "composition.question" in kinds
        changes = (await get_comp(run.c, run.cid, run.creator))["changes"]
        assert [c["kind"] for c in changes] == ["question", "answer"]
        assert "yes, once" not in json.dumps(changes) and "DB watcher" not in json.dumps(changes)


async def test_question_timeout_answers_timed_out(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, env=ENV) as run:
        q = await _ask(run, text="still there?", timeout_s=1)
        evt = await run.wait_coord_event("composition.answer")
        assert evt["payload"]["status"] == "timed_out"
        assert evt["payload"]["answer"] is None and evt["payload"]["option"] is None
        r = await run.c.post(f"/v1/compositions/{run.cid}/questions/{q['question_id']}/answer",
                             headers=bearer(run.creator), json={"answer": "yes"})
        assert code(r) == (404, "question_not_found")


async def test_pending_question_cancelled_on_end(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, env=ENV) as run:
        await _ask(run, text="go on?")
        # the coordinator long-polls its inbox while the operator closes
        waiter = asyncio.create_task(run.c.post(
            f"/v1/sessions/{run.sid}/participants/me/inbox/wait",
            headers=bearer(run.coord_token), json={"timeout_seconds": 5}))
        await asyncio.sleep(0.3)
        await run.close()
        r = await waiter
        names = [m["name"] for m in r.json().get("messages", [])]
        assert "composition.answer" in names, r.text
        answer = next(m for m in r.json()["messages"] if m["name"] == "composition.answer")
        assert answer["payload"]["status"] == "cancelled"
        assert answer["payload"]["answer"] is None


async def test_answer_needs_operator_credential(tmp_path: Path) -> None:
    async with running(tmp_path, env=ENV) as run:
        q = await _ask(run, text="?")
        path = f"/v1/compositions/{run.cid}/questions/{q['question_id']}/answer"
        assert run.team_token is not None
        for token in (run.coord_token, run.team_token):
            r = await run.c.post(path, headers=bearer(token), json={"answer": "yes"})
            assert code(r) == (403, "permission_denied")
        jt = (await run.c.post(f"/v1/sessions/{run.sid}/join-tokens",
                               headers=bearer(run.creator))).json()["join_token"]
        r = await run.c.post(path, headers=bearer(jt), json={"answer": "yes"})
        assert code(r) == (404, "composition_not_found")
        # the operator cannot ask, a member cannot ask
        for token in (run.creator, run.team_token):
            r = await run.c.post(f"/v1/compositions/{run.cid}/questions",
                                 headers=bearer(token), json={"text": "x"})
            assert code(r) == (403, "permission_denied")
        r = await run.c.post(path, headers=bearer(run.creator), json={})
        assert code(r) == (400, "invalid_request")
        r = await run.c.post(path, headers=bearer(run.creator), json={"option": 0})
        assert code(r) == (400, "invalid_request")  # the question had no options


async def test_question_and_alert_caps(tmp_path: Path) -> None:
    async with running(tmp_path, team=False, env=ENV) as run:
        for i in range(3):
            await _ask(run, text=f"q{i}")
        base = f"/v1/compositions/{run.cid}"
        h = bearer(run.coord_token)
        r = await run.c.post(f"{base}/questions", headers=h, json={"text": "q4"})
        assert code(r) == (409, "composition_limit") and "3" in r.json()["error"]["message"]
        for bad in ({"text": "x" * 4097}, {"text": "x", "options": ["a"] * 9},
                    {"text": "x", "timeout_s": 0}, {"text": ""}, {"text": "x", "y": 1}):
            r = await run.c.post(f"{base}/questions", headers=h, json=bad)
            assert code(r) == (400, "invalid_request"), bad
        for i in range(10):
            r = await run.c.post(f"{base}/alerts", headers=h, json={"level": "info",
                                                                   "text": f"a{i}"})
            assert r.status_code == 200, r.text
        r = await run.c.post(f"{base}/alerts", headers=h, json={"level": "info", "text": "x"})
        assert code(r) == (409, "composition_limit")
        r = await run.c.post(f"{base}/alerts", headers=h, json={"level": "panic", "text": "x"})
        assert code(r) == (400, "invalid_request")


async def test_alert_visible_to_operator_and_event_has_no_text(tmp_path: Path) -> None:
    async with running(tmp_path, env=ENV) as run:
        secret = "ALERT-" + secrets.token_hex(6)
        r = await run.c.post(f"/v1/compositions/{run.cid}/alerts",
                             headers=bearer(run.coord_token),
                             json={"level": "problem", "text": secret})
        a = r.json()
        comp = await get_comp(run.c, run.cid, run.alice)
        assert comp["alerts"][0]["text"] == secret and comp["alerts"][0]["level"] == "problem"
        ev = next(e for e in await run.events() if e["kind"] == "composition.alert")
        assert ev["data"] == {"composition_id": run.cid, "session_id": run.sid,
                              "alert_id": a["alert_id"], "level": "problem"}
        assert secret not in json.dumps(await run.events())
        assert secret not in json.dumps(comp["changes"])


async def test_questions_hidden_from_team_members_and_after_end(tmp_path: Path) -> None:
    async with running(tmp_path, env=ENV) as run:
        nonce_q, nonce_a = "Q-" + secrets.token_hex(6), "A-" + secrets.token_hex(6)
        q = await _ask(run, text=nonce_q)
        await run.c.post(f"/v1/compositions/{run.cid}/questions/{q['question_id']}/answer",
                         headers=bearer(run.creator), json={"answer": nonce_a})
        await _ask(run, text=nonce_q + "-pending")
        await run.c.post(f"/v1/compositions/{run.cid}/alerts", headers=bearer(run.coord_token),
                         json={"level": "info", "text": nonce_a + "-alert"})
        assert run.team_token is not None
        r = await run.c.get(f"/v1/compositions/{run.cid}", headers=bearer(run.team_token))
        assert code(r) == (404, "composition_not_found")
        await run.close()
        comp = await get_comp(run.c, run.cid, run.alice)
        assert "questions" not in comp and "alerts" not in comp
        # never in the broker's DB files
        await asyncio.sleep(0.2)
        for f in tmp_path.glob("*.db*"):
            data = f.read_bytes()
            assert nonce_q.encode() not in data and nonce_a.encode() not in data, f.name
