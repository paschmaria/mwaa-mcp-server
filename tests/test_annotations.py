"""Tool annotations and read-only registration."""

import json
import os
import subprocess
import sys

import pytest
from fastmcp import Client

from mwaa_mcp_server import server

EXPECTED_WRITES = {
    "create_environment": {"destructiveHint": False, "idempotentHint": False},
    "update_environment": {"destructiveHint": True, "idempotentHint": False},
    "delete_environment": {"destructiveHint": True, "idempotentHint": True},
    "trigger_dag_run": {"destructiveHint": False, "idempotentHint": False},
    "clear_task_instances": {"destructiveHint": True, "idempotentHint": False},
    "rerun_failed_tasks": {"destructiveHint": True, "idempotentHint": False},
    "create_cli_token": {"destructiveHint": False, "idempotentHint": False},
    "create_web_login_token": {"destructiveHint": False, "idempotentHint": False},
}
OFFLINE = {"airflow_best_practices", "dag_design_guidance"}


async def _tools():
    async with Client(server.mcp) as client:
        return await client.list_tools()


@pytest.mark.asyncio
async def test_every_tool_is_annotated():
    for tool in await _tools():
        a = tool.annotations
        assert a is not None, tool.name
        assert tool.title and a.title == tool.title, tool.name
        hints = (a.read_only_hint, a.destructive_hint, a.idempotent_hint, a.open_world_hint)
        assert None not in hints, tool.name
        assert a.open_world_hint is (tool.name not in OFFLINE), tool.name


@pytest.mark.asyncio
async def test_write_tools_are_marked_and_tracked():
    tools = {t.name: t.annotations for t in await _tools()}
    assert set(EXPECTED_WRITES) <= server.WRITE_TOOLS
    for name, a in tools.items():
        if name in server.WRITE_TOOLS:
            assert a.read_only_hint is False, name
            if name in EXPECTED_WRITES:
                assert a.destructive_hint is EXPECTED_WRITES[name]["destructiveHint"], name
                assert a.idempotent_hint is EXPECTED_WRITES[name]["idempotentHint"], name
        else:
            assert a.read_only_hint is True and a.destructive_hint is False, name


def _registered_names(readonly_env):
    env = {k: v for k, v in os.environ.items() if k != "MWAA_MCP_READONLY"}
    if readonly_env is not None:
        env["MWAA_MCP_READONLY"] = readonly_env
    code = (
        "import asyncio, json\n"
        "from mwaa_mcp_server.server import mcp, WRITE_TOOLS\n"
        "names = [t.name for t in asyncio.run(mcp.list_tools())]\n"
        "print(json.dumps({'names': names, 'writes': sorted(WRITE_TOOLS)}))\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True
    )
    return json.loads(out.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("readonly_env", [None, "true", "TRUE", "1", "yes", " true"])
def test_read_only_by_default_registers_no_write_tools(readonly_env):
    result = _registered_names(readonly_env)
    assert set(EXPECTED_WRITES) <= set(result["writes"])
    assert not set(result["writes"]) & set(result["names"])
    assert "list_dag_runs" in result["names"]


@pytest.mark.parametrize("readonly_env", ["false", "0", "off", "No"])
def test_writes_register_when_read_only_is_off(readonly_env):
    result = _registered_names(readonly_env)
    assert set(result["writes"]) <= set(result["names"])
