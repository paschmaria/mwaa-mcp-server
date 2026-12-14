"""Confirmation before destructive actions: elicitation, or confirm=true without it."""

import json
from unittest.mock import Mock

import pytest
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult

from awslabs.mwaa_mcp_server import server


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


async def call(name, args, handler=None):
    async with Client(server.mcp, elicitation_handler=handler) as client:
        return await client.call_tool_mcp(name, args)


@pytest.mark.asyncio
async def test_delete_proceeds_only_when_the_user_accepts(mwaa):
    handler = answering("accept", True)
    result = await call("delete_environment", {"name": "env-a"}, handler)
    assert result.isError is False
    assert "env-a" in handler.asked[0]
    mwaa.delete_environment.assert_called_once_with(Name="env-a")


@pytest.mark.asyncio
@pytest.mark.parametrize("action,value", [("decline", None), ("cancel", None), ("accept", False)])
async def test_delete_never_proceeds_on_decline_cancel_or_unticked(mwaa, action, value):
    result = await call("delete_environment", {"name": "env-a"}, answering(action, value))
    assert result.isError is True
    assert "nothing was changed" in result.content[0].text
    mwaa.delete_environment.assert_not_called()


@pytest.mark.asyncio
async def test_confirm_argument_does_not_skip_the_prompt(mwaa):
    result = await call(
        "delete_environment", {"name": "env-a", "confirm": True}, answering("decline")
    )
    assert result.isError is True
    mwaa.delete_environment.assert_not_called()


@pytest.mark.asyncio
async def test_without_elicitation_confirm_true_is_required(mwaa):
    refused = await call("delete_environment", {"name": "env-a"})
    assert refused.isError is True
    assert "confirm=true" in refused.content[0].text
    mwaa.delete_environment.assert_not_called()

    allowed = await call("delete_environment", {"name": "env-a", "confirm": True})
    assert allowed.isError is False
    mwaa.delete_environment.assert_called_once_with(Name="env-a")


@pytest.mark.asyncio
async def test_update_names_the_changes_and_sends_only_them(mwaa):
    handler = answering("accept", True)
    result = await call("update_environment", {"name": "env-a", "max_workers": 5}, handler)
    assert result.isError is False
    assert "env-a" in handler.asked[0] and "max_workers" in handler.asked[0]
    mwaa.update_environment.assert_called_once_with(Name="env-a", MaxWorkers=5)


@pytest.mark.asyncio
async def test_update_with_nothing_to_change_asks_nothing(mwaa):
    handler = answering("accept", True)
    result = await call("update_environment", {"name": "env-a"}, handler)
    assert result.isError is True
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
async def test_clear_dry_run_needs_no_confirmation(mwaa):
    _clear_responses(mwaa, [{"task_id": "t1", "dag_run_id": "r1"}])
    handler = answering("decline")
    result = await call("clear_task_instances", CLEAR_ARGS, handler)
    assert result.isError is False
    assert handler.asked == []
    assert [b["dry_run"] for b in _bodies(mwaa)] == [True]


@pytest.mark.asyncio
async def test_clear_apply_shows_what_it_affects_then_clears(mwaa):
    _clear_responses(
        mwaa,
        [
            {"task_id": "t1", "dag_run_id": "r1", "map_index": -1},
            {"task_id": "t2", "dag_run_id": "r1", "map_index": 0},
            {"task_id": "t1", "dag_run_id": "r0"},
        ],
    )
    handler = answering("accept", True)
    result = await call("clear_task_instances", {**CLEAR_ARGS, "dry_run": False}, handler)
    assert result.isError is False
    assert "3 task instance(s)" in handler.asked[0]
    assert "t2[0]" in handler.asked[0] and "t1 (run r0)" in handler.asked[0]
    assert [b["dry_run"] for b in _bodies(mwaa)] == [True, False]


@pytest.mark.asyncio
async def test_clear_apply_declined_only_dry_runs(mwaa):
    _clear_responses(mwaa, [{"task_id": "t1", "dag_run_id": "r1"}])
    result = await call(
        "clear_task_instances", {**CLEAR_ARGS, "dry_run": False}, answering("decline")
    )
    assert result.isError is True
    assert [b["dry_run"] for b in _bodies(mwaa)] == [True]
