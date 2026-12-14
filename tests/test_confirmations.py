"""Confirmation before destructive actions: elicitation, or confirm=true without it.

Every client-driven test runs twice: on a handshake-era connection, where the server asks
with a server-initiated elicitation, and on a 2026-07-28 connection, where it asks with a
multi round-trip request (InputRequiredResult) and the client retries with the answer.
"""

import hashlib
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult
from fastmcp.exceptions import ToolError
from mcp.types import ClientCapabilities, ElicitationCapability, InputRequiredResult
from mcp.types import ElicitResult as WireElicitResult
from mcp_types import FormElicitationCapability, UrlElicitationCapability

from mwaa_mcp_server import server

ERAS = ["legacy", "auto"]


@pytest.fixture
def mwaa(monkeypatch):
    client = Mock()
    client.delete_environment.return_value = {}
    client.update_environment.return_value = {"Arn": "arn:env"}
    monkeypatch.setattr(server.tools, "mwaa_client", client)
    monkeypatch.setattr(server.tools, "readonly", False)
    return client


def answering(action, value=None):
    asked = []

    async def handler(message, response_type, params, context):
        asked.append(message)
        content = None if value is None else {"value": value}
        return ElicitResult(action=action, content=content)

    handler.asked = asked
    return handler


@pytest.fixture(params=ERAS)
def era(request):
    return request.param


async def call(name, args, handler=None, mode="auto"):
    async with Client(server.mcp, elicitation_handler=handler, mode=mode) as client:
        return await client.call_tool_mcp(name, args)


@pytest.mark.asyncio
async def test_delete_proceeds_only_when_the_user_accepts(mwaa, era):
    handler = answering("accept", True)
    result = await call("delete_environment", {"name": "env-a"}, handler, mode=era)
    assert result.is_error is False
    assert "env-a" in handler.asked[0]
    mwaa.delete_environment.assert_called_once_with(Name="env-a")


@pytest.mark.asyncio
@pytest.mark.parametrize("action,value", [("decline", None), ("cancel", None), ("accept", False)])
async def test_delete_never_proceeds_on_decline_cancel_or_unticked(mwaa, era, action, value):
    result = await call("delete_environment", {"name": "env-a"}, answering(action, value), mode=era)
    assert result.is_error is True
    assert "nothing was changed" in result.content[0].text
    mwaa.delete_environment.assert_not_called()


@pytest.mark.asyncio
async def test_confirm_argument_does_not_skip_the_prompt(mwaa, era):
    result = await call(
        "delete_environment", {"name": "env-a", "confirm": True}, answering("decline"), mode=era
    )
    assert result.is_error is True
    mwaa.delete_environment.assert_not_called()


@pytest.mark.asyncio
async def test_without_elicitation_confirm_true_is_required(mwaa, era):
    refused = await call("delete_environment", {"name": "env-a"}, mode=era)
    assert refused.is_error is True
    assert "confirm=true" in refused.content[0].text
    mwaa.delete_environment.assert_not_called()

    allowed = await call("delete_environment", {"name": "env-a", "confirm": True}, mode=era)
    assert allowed.is_error is False
    mwaa.delete_environment.assert_called_once_with(Name="env-a")


@pytest.mark.asyncio
async def test_update_names_the_changes_and_sends_only_them(mwaa, era):
    handler = answering("accept", True)
    result = await call(
        "update_environment", {"name": "env-a", "max_workers": 5}, handler, mode=era
    )
    assert result.is_error is False
    assert "env-a" in handler.asked[0] and "max_workers=5" in handler.asked[0]
    mwaa.update_environment.assert_called_once_with(Name="env-a", MaxWorkers=5)


@pytest.mark.asyncio
async def test_update_with_nothing_to_change_asks_nothing(mwaa, era):
    handler = answering("accept", True)
    result = await call("update_environment", {"name": "env-a"}, handler, mode=era)
    assert result.is_error is True
    assert handler.asked == []
    mwaa.update_environment.assert_not_called()


def _clear_responses(mwaa, task_instances):
    mwaa.invoke_rest_api.return_value = {
        "RestApiResponse": {"task_instances": task_instances},
        "RestApiStatusCode": 200,
    }


def _bodies(mwaa):
    return [json.loads(c.kwargs["Body"]) for c in mwaa.invoke_rest_api.call_args_list]


CLEAR_ARGS = {"environment_name": "env", "dag_id": "d", "dag_run_id": "r1", "task_ids": ["t1"]}


@pytest.mark.asyncio
async def test_clear_dry_run_needs_no_confirmation(mwaa, era):
    _clear_responses(mwaa, [{"task_id": "t1", "dag_run_id": "r1"}])
    handler = answering("decline")
    result = await call("clear_task_instances", CLEAR_ARGS, handler, mode=era)
    assert result.is_error is False
    assert handler.asked == []
    assert [b["dry_run"] for b in _bodies(mwaa)] == [True]


@pytest.mark.asyncio
async def test_clear_apply_shows_what_it_affects_then_clears(mwaa, era):
    _clear_responses(
        mwaa,
        [
            {"task_id": "t1", "dag_run_id": "r1", "map_index": -1},
            {"task_id": "t2", "dag_run_id": "r1", "map_index": 0},
            {"task_id": "t1", "dag_run_id": "r0"},
        ],
    )
    handler = answering("accept", True)
    result = await call("clear_task_instances", {**CLEAR_ARGS, "dry_run": False}, handler, mode=era)
    assert result.is_error is False
    assert "3 task instance(s)" in handler.asked[0]
    assert "t2[0]" in handler.asked[0] and "t1 (run r0)" in handler.asked[0]
    # A 2026-07-28 retry runs the tool again, so it previews again before clearing.
    previews = [True] if era == "legacy" else [True, True]
    assert [b["dry_run"] for b in _bodies(mwaa)] == previews + [False]


@pytest.mark.asyncio
async def test_clear_apply_declined_only_dry_runs(mwaa, era):
    _clear_responses(mwaa, [{"task_id": "t1", "dag_run_id": "r1"}])
    result = await call(
        "clear_task_instances", {**CLEAR_ARGS, "dry_run": False}, answering("decline"), mode=era
    )
    assert result.is_error is True
    assert False not in [b["dry_run"] for b in _bodies(mwaa)]


def _modern_ctx(state=None, answer=None, elicitation=None):
    session = Mock()
    session.client_capabilities = ClientCapabilities(
        elicitation=elicitation if elicitation is not None else ElicitationCapability()
    )
    return SimpleNamespace(
        session=session,
        request_context=SimpleNamespace(protocol_version="2026-07-28"),
        request_state=state,
        input_responses=None if answer is None else {"confirm": answer},
    )


QUESTION = "Delete MWAA environment 'env-a'?"
STATE = "confirm:" + hashlib.sha256(f"{QUESTION}\0".encode()).hexdigest()
ACCEPT = WireElicitResult(action="accept", content={"value": True})


@pytest.mark.asyncio
async def test_modern_first_round_asks_with_state_bound_to_the_question():
    ask = await server._confirm(_modern_ctx(), QUESTION, confirm=True)
    assert isinstance(ask, InputRequiredResult)
    assert ask.request_state == STATE
    assert ask.input_requests["confirm"].params.message == QUESTION


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [None, "confirm:other", "anything"])
async def test_modern_accept_without_the_minted_state_only_asks_again(state):
    ask = await server._confirm(_modern_ctx(state, ACCEPT), QUESTION, confirm=True)
    assert isinstance(ask, InputRequiredResult)


@pytest.mark.asyncio
async def test_modern_state_without_an_answer_asks_again():
    assert isinstance(
        await server._confirm(_modern_ctx(STATE), QUESTION, False), InputRequiredResult
    )


@pytest.mark.asyncio
async def test_modern_minted_state_and_ticked_accept_approves():
    assert await server._confirm(_modern_ctx(STATE, ACCEPT), QUESTION, confirm=False) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        WireElicitResult(action="decline"),
        WireElicitResult(action="cancel"),
        WireElicitResult(action="accept", content={"value": False}),
        WireElicitResult(action="accept", content={}),
    ],
)
async def test_modern_refusal_raises(answer):
    with pytest.raises(ToolError, match="nothing was changed"):
        await server._confirm(_modern_ctx(STATE, answer), QUESTION, confirm=True)


@pytest.mark.asyncio
async def test_modern_clear_asks_again_when_the_affected_set_changes_past_the_shown_list(mwaa):
    many = [{"task_id": f"t{i}", "dag_run_id": "r1"} for i in range(20)]
    changed = many[:-1] + [{"task_id": "other", "dag_run_id": "r1"}]
    mwaa.invoke_rest_api.side_effect = [
        {"RestApiResponse": {"task_instances": rows}, "RestApiStatusCode": 200}
        for rows in (many, changed, changed, changed)
    ]
    handler = answering("accept", True)
    result = await call("clear_task_instances", {**CLEAR_ARGS, "dry_run": False}, handler)
    assert result.is_error is False
    assert len(handler.asked) == 2 and handler.asked[0] == handler.asked[1]
    assert [b["dry_run"] for b in _bodies(mwaa)] == [True, True, True, False]


@pytest.mark.asyncio
async def test_url_only_elicitation_client_is_not_sent_a_form_and_needs_confirm():
    url_only = ElicitationCapability(url=UrlElicitationCapability())
    with pytest.raises(ToolError, match="confirm=true"):
        await server._confirm(_modern_ctx(elicitation=url_only), QUESTION, confirm=False)
    assert await server._confirm(_modern_ctx(elicitation=url_only), QUESTION, True) is None
    form = ElicitationCapability(form=FormElicitationCapability(), url=UrlElicitationCapability())
    assert isinstance(
        await server._confirm(_modern_ctx(elicitation=form), QUESTION, True), InputRequiredResult
    )
