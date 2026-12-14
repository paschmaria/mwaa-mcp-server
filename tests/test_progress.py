"""Progress notifications and bounded waits."""

import itertools
import subprocess
import sys
from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastmcp import Client

from awslabs.mwaa_mcp_server import server
from awslabs.mwaa_mcp_server import tools as tools_module


def _run(state):
    return {"RestApiResponse": {"dag_run_id": "r1", "state": state}, "RestApiStatusCode": 200}


@pytest.fixture
def mwaa(monkeypatch):
    client = Mock()
    monkeypatch.setattr(server.tools, "mwaa_client", client)
    return client


@pytest.fixture
def no_sleep():
    with patch.object(tools_module.asyncio, "sleep", AsyncMock()) as sleep:
        yield sleep


def clock(step):
    ticks = itertools.count(0, step)
    return patch.object(tools_module.time, "monotonic", side_effect=lambda: next(ticks))


@pytest.mark.asyncio
async def test_wait_for_dag_run_polls_until_terminal_and_reports_each_poll(mwaa, no_sleep):
    mwaa.invoke_rest_api.side_effect = [_run("queued"), _run("running"), _run("success")]
    seen = []

    async def progress(done, total, message):
        seen.append((done, total, message))

    with clock(10):
        result = await server.tools.wait_for_dag_run(
            "env", "d", "r1", timeout_seconds=600, poll_interval_seconds=1, progress=progress
        )

    assert result["state"] == "success" and result["finished"] and not result["timed_out"]
    assert result["polls"] == 3
    assert [m for _, _, m in seen] == ["d r1: queued", "d r1: running", "d r1: success"]
    assert all(total == 600 for _, total, _ in seen)
    assert [c.args[0] for c in no_sleep.await_args_list] == [5, 5]


@pytest.mark.asyncio
async def test_wait_for_dag_run_stops_at_the_timeout(mwaa, no_sleep):
    mwaa.invoke_rest_api.return_value = _run("running")
    with clock(4):
        result = await server.tools.wait_for_dag_run("env", "d", "r1", timeout_seconds=10)
    assert result["timed_out"] and not result["finished"]
    assert result["state"] == "running"
    assert result["elapsed_seconds"] >= 10


@pytest.mark.asyncio
async def test_wait_timeout_is_capped(mwaa, no_sleep):
    mwaa.invoke_rest_api.return_value = _run("success")
    with clock(1):
        result = await server.tools.wait_for_dag_run("env", "d", "r1", timeout_seconds=10**6)
    assert result["timeout_seconds"] == tools_module.MAX_WAIT_SECONDS


@pytest.mark.asyncio
async def test_wait_for_environment_settles_or_reads_deleted(mwaa, no_sleep):
    from botocore.exceptions import ClientError

    mwaa.get_environment.side_effect = [
        {"Environment": {"Name": "e", "Status": "UPDATING"}},
        {"Environment": {"Name": "e", "Status": "AVAILABLE"}},
    ]
    with clock(1):
        result = await server.tools.wait_for_environment("e", timeout_seconds=100)
    assert result["status"] == "AVAILABLE" and result["polls"] == 2

    mwaa.get_environment.side_effect = [
        {"Environment": {"Name": "e", "Status": "DELETING"}},
        ClientError({"Error": {"Code": "ResourceNotFoundException", "Message": "x"}}, "Get"),
    ]
    with clock(1):
        result = await server.tools.wait_for_environment("e", timeout_seconds=100)
    assert result["status"] == "DELETED" and result["finished"]


@pytest.mark.asyncio
async def test_wait_tool_sends_progress_notifications(mwaa, no_sleep):
    mwaa.invoke_rest_api.side_effect = [_run("running"), _run("failed")]
    notes = []

    async def on_progress(progress, total, message):
        notes.append(message)

    async with Client(server.mcp, progress_handler=on_progress) as client:
        result = await client.call_tool(
            "wait_for_dag_run", {"environment_name": "env", "dag_id": "d", "dag_run_id": "r1"}
        )
    assert result.structured_content["state"] == "failed"
    assert notes == ["d r1: running", "d r1: failed"]


@pytest.mark.asyncio
async def test_wait_tool_surfaces_api_errors(mwaa, no_sleep):
    from botocore.exceptions import ClientError

    mwaa.invoke_rest_api.side_effect = ClientError(
        {"Error": {"Code": "RestApiClientException", "Message": "nope"}}, "InvokeRestApi"
    )
    async with Client(server.mcp) as client:
        result = await client.call_tool_mcp(
            "wait_for_dag_run", {"environment_name": "env", "dag_id": "d", "dag_run_id": "r1"}
        )
    assert result.isError is True and "nope" in result.content[0].text


@pytest.mark.asyncio
async def test_list_environments_reports_progress_per_environment(mwaa):
    mwaa.list_environments.return_value = {"Environments": ["a", "b"]}
    mwaa.get_environment.return_value = {"Environment": {"Status": "AVAILABLE"}}
    notes = []

    async def on_progress(progress, total, message):
        notes.append((progress, total, message))

    async with Client(server.mcp, progress_handler=on_progress) as client:
        await client.call_tool("list_environments", {})
    assert notes == [(0, 2, "Describing a"), (1, 2, "Describing b")]


@pytest.mark.asyncio
async def test_waits_offer_background_tasks_when_task_support_is_installed():
    pytest.importorskip("docket")
    async with Client(server.mcp) as client:
        tools = {t.name: t for t in await client.list_tools()}
    for name in ("wait_for_dag_run", "wait_for_environment"):
        assert tools[name].execution.taskSupport == "optional"


BACKGROUND_TASK_SCRIPT = """
import asyncio
from unittest.mock import AsyncMock, Mock, patch
from fastmcp import Client
from awslabs.mwaa_mcp_server import server, tools

server.tools.mwaa_client = Mock()
server.tools.mwaa_client.invoke_rest_api.side_effect = [
    {"RestApiResponse": {"state": s}, "RestApiStatusCode": 200} for s in ("running", "success")
]

async def main():
    async with Client(server.mcp) as client:
        task = await client.call_tool(
            "wait_for_dag_run",
            {"environment_name": "env", "dag_id": "d", "dag_run_id": "r1"},
            task=True,
        )
        result = await task.result()
    print(result.structured_content["state"], result.structured_content["polls"])

with patch.object(tools.asyncio, "sleep", AsyncMock()):
    asyncio.run(main())
"""


def test_wait_runs_as_a_background_task():
    # A fresh process: FastMCP starts its Docket worker with the first client session.
    pytest.importorskip("docket")
    out = subprocess.run(
        [sys.executable, "-c", BACKGROUND_TASK_SCRIPT], capture_output=True, text=True, check=True
    )
    assert out.stdout.split() == ["success", "2"]
