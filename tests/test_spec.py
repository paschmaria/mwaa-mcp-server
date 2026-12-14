"""Deterministic tool ordering and trace-context passthrough."""

import os
import subprocess
import sys

import pytest
from fastmcp import Client
from fastmcp.server import telemetry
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
async def test_trace_context_in_meta_is_extracted_for_the_server_span(monkeypatch):
    seen = []
    extract = telemetry.extract_trace_context

    def spy(meta):
        context = extract(meta)
        seen.append(trace.get_current_span(context).get_span_context())
        return context

    monkeypatch.setattr(telemetry, "extract_trace_context", spy)
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    async with Client(server.mcp) as client:
        await client.call_tool(
            "airflow_best_practices",
            {},
            meta={"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01", "tracestate": "k=v"},
        )
    assert any(format(s.trace_id, "032x") == trace_id for s in seen)
    assert any(s.trace_state.get("k") == "v" for s in seen)
