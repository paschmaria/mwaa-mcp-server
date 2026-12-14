"""Protocol behaviour: eras, server identity, cache hints, tool order, trace context."""

import importlib.metadata
import os
import subprocess
import sys

import fastmcp
import pytest
from fastmcp import Client
from opentelemetry import trace

from mwaa_mcp_server import server

LIST_TOOLS = """
import asyncio, os
os.environ["MWAA_MCP_READONLY"] = "false"
from fastmcp import Client
from mwaa_mcp_server.server import mcp

async def main():
    async with Client(mcp) as client:
        print(",".join(t.name for t in await client.list_tools()))

asyncio.run(main())
"""


def _tool_names_in_a_fresh_process():
    out = subprocess.run(
        [sys.executable, "-c", LIST_TOOLS],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, "PYTHONHASHSEED": "random"},
    )
    return out.stdout.strip().split(",")


def test_tools_list_order_is_the_same_every_time():
    first = _tool_names_in_a_fresh_process()
    assert len(first) == len(set(first)) > 20
    assert _tool_names_in_a_fresh_process() == first


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["legacy", "auto"])
async def test_trace_context_in_meta_is_the_parent_inside_the_tool(monkeypatch, mode):
    seen = []

    async def list_environments(max_results=None, progress=None):
        seen.append(trace.get_current_span().get_span_context())
        return {"Environments": []}

    monkeypatch.setattr(server.tools, "list_environments", list_environments)
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    async with Client(server.mcp, mode=mode) as client:
        await client.call_tool(
            "list_environments",
            {},
            meta={"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01", "tracestate": "k=v"},
        )
    (span,) = seen
    assert format(span.trace_id, "032x") == trace_id
    assert span.trace_state.get("k") == "v"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,version", [("legacy", "2025-11-25"), ("auto", "2026-07-28")])
async def test_both_protocol_eras_are_served_and_report_the_package_version(mode, version):
    async with Client(server.mcp, mode=mode) as client:
        assert client.protocol_version == version
        assert client.server_info.name == "mwaa-mcp-server"
        assert client.server_info.version == importlib.metadata.version("mwaa-mcp-server")
        assert client.server_info.version != fastmcp.__version__


@pytest.mark.asyncio
async def test_lists_carry_cache_hints_and_live_reads_are_stale_at_once(monkeypatch):
    async def list_dag_runs(**kwargs):
        return {"dag_runs": []}

    monkeypatch.setattr(server.tools, "list_dag_runs", list_dag_runs)
    async with Client(server.mcp) as client:
        tools = await client.session.list_tools()
        assert tools.ttl_ms == server.LIST_CACHE_TTL_SECONDS * 1000
        assert tools.cache_scope == "private"
        read = await client.session.read_resource("mwaa://dag_runs/env/etl")
        assert read.ttl_ms == 0 and read.cache_scope == "private"
        assert read.contents[0].mime_type == "application/json"
