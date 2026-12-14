"""Typed tool results: outputSchema, structuredContent and errors."""

import json
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError
from fastmcp import Client

from awslabs.mwaa_mcp_server import server

TEXT_ONLY = {"airflow_best_practices", "dag_design_guidance"}


@pytest.fixture
def mwaa(monkeypatch):
    client = Mock()
    monkeypatch.setattr(server.tools, "mwaa_client", client)
    monkeypatch.setattr(server.tools, "readonly", False)
    return client


@pytest.mark.asyncio
async def test_tools_advertise_typed_output_schemas():
    async with Client(server.mcp) as client:
        tools = await client.list_tools()
    for tool in tools:
        if tool.name in TEXT_ONLY:
            continue
        schema = tool.outputSchema
        assert schema and schema.get("type") == "object", tool.name
        assert schema.get("properties"), tool.name
    by_name = {t.name: t.outputSchema for t in tools}
    assert set(by_name["list_dag_runs"]["required"]) == {"summary", "dag_runs", "pagination"}
    assert "RestApiResponse" in by_name["get_dag"]["properties"]


@pytest.mark.asyncio
async def test_list_dag_runs_returns_structured_content_and_matching_text(mwaa):
    runs = [{"dag_run_id": f"r{i}", "state": "success"} for i in range(30)]
    mwaa.invoke_rest_api.return_value = {
        "RestApiResponse": {"dag_runs": runs, "total_entries": 30},
        "RestApiStatusCode": 200,
    }
    async with Client(server.mcp) as client:
        result = await client.call_tool_mcp(
            "list_dag_runs", {"environment_name": "env", "dag_id": "d"}
        )
    data = result.structuredContent
    assert result.isError is False
    assert [r["dag_run_id"] for r in data["dag_runs"]] == [f"r{i}" for i in range(25)]
    assert data["pagination"]["has_more"] is True
    assert data["pagination"]["next_resource_uri"].startswith("mwaa://dag_runs/env/d?")
    assert json.loads(result.content[0].text) == data


@pytest.mark.asyncio
async def test_airflow_passthrough_keeps_its_field_names(mwaa):
    mwaa.invoke_rest_api.return_value = {
        "RestApiResponse": {"dag_id": "d", "is_paused": False},
        "RestApiStatusCode": 200,
        "ResponseMetadata": {"RequestId": "abc"},
    }
    async with Client(server.mcp) as client:
        result = await client.call_tool("get_dag", {"environment_name": "env", "dag_id": "d"})
    assert result.structured_content["RestApiResponse"] == {"dag_id": "d", "is_paused": False}
    assert result.structured_content["RestApiStatusCode"] == 200
    assert result.structured_content["ResponseMetadata"] == {"RequestId": "abc"}


@pytest.mark.asyncio
async def test_errors_become_tool_errors_with_the_payload(mwaa):
    mwaa.invoke_rest_api.side_effect = ClientError(
        {
            "Error": {"Code": "RestApiClientException", "Message": ""},
            "RestApiStatusCode": 404,
            "RestApiResponse": {"detail": "DAG not found"},
        },
        "InvokeRestApi",
    )
    async with Client(server.mcp) as client:
        result = await client.call_tool_mcp("get_dag", {"environment_name": "env", "dag_id": "x"})
    assert result.isError is True
    payload = json.loads(result.content[0].text)
    assert payload["rest_api_status_code"] == 404
    assert payload["rest_api_response"] == {"detail": "DAG not found"}


@pytest.mark.asyncio
async def test_environment_list_is_typed(mwaa):
    mwaa.list_environments.return_value = {"Environments": ["a"]}
    mwaa.get_environment.return_value = {"Environment": {"Name": "a", "Status": "AVAILABLE"}}
    async with Client(server.mcp) as client:
        result = await client.call_tool("list_environments", {})
    assert result.structured_content["Environments"][0]["Status"] == "AVAILABLE"
