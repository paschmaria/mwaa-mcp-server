"""Whole-job tools: diagnose, rerun failed tasks, slow runs, DAG changes."""

import json
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest
from botocore.exceptions import ClientError
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult

from mwaa_mcp_server import server

TRACEBACK = "\n".join(
    [
        "[2026-01-01] INFO - starting",
        "Traceback (most recent call last):",
        '  File "/dags/etl.py", line 3, in load',
        "KeyError: 'customer_id'",
        "[2026-01-01] ERROR - Task failed with exception",
    ]
)


class FakeAirflow:
    """Answers invoke_rest_api by path; records every call."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def __call__(self, **kwargs):
        url = urlsplit(kwargs["Path"])
        query = parse_qs(url.query)
        body = json.loads(kwargs["Body"]) if "Body" in kwargs else None
        self.calls.append((kwargs["Method"], url.path, query, body))
        for (method, path), answer in self.routes.items():
            if method == kwargs["Method"] and path == url.path:
                result = answer(query, body) if callable(answer) else answer
                if isinstance(result, Exception):
                    raise result
                return {"RestApiResponse": result, "RestApiStatusCode": 200}
        raise ClientError(
            {
                "Error": {"Code": "RestApiClientException", "Message": "Not Found"},
                "RestApiStatusCode": 404,
            },
            "InvokeRestApi",
        )


@pytest.fixture
def airflow(monkeypatch):
    def install(routes):
        fake = FakeAirflow(routes)
        client = Mock()
        client.invoke_rest_api.side_effect = fake
        monkeypatch.setattr(server.tools, "mwaa_client", client)
        return fake

    return install


RUN_PATH = "/dags/etl/dagRuns/r1"
TIS_PATH = f"{RUN_PATH}/taskInstances"


def _tis(*rows):
    return {
        "task_instances": [
            {"task_id": t, "state": s, "try_number": 1, "map_index": -1, **extra}
            for t, s, *rest in rows
            for extra in [rest[0] if rest else {}]
        ],
        "total_entries": len(rows),
    }


@pytest.mark.asyncio
async def test_diagnose_reads_failed_logs_and_links_them(airflow):
    airflow(
        {
            ("GET", RUN_PATH): {"dag_run_id": "r1", "state": "failed"},
            ("GET", TIS_PATH): _tis(
                ("extract", "success"), ("load", "failed"), ("report", "upstream_failed")
            ),
            ("GET", f"{TIS_PATH}/load/logs/1"): {"content": TRACEBACK},
        }
    )
    notes = []

    async def on_progress(progress, total, message):
        notes.append(message)

    async with Client(server.mcp, progress_handler=on_progress) as client:
        result = await client.call_tool(
            "diagnose_dag_run", {"environment_name": "env", "dag_id": "etl", "dag_run_id": "r1"}
        )

    data = result.structured_content
    assert data["state"] == "failed"
    assert data["task_state_counts"] == {"success": 1, "failed": 1, "upstream_failed": 1}
    assert data["upstream_failed_task_ids"] == ["report"]
    (finding,) = data["failed_tasks"]
    assert finding["task_id"] == "load"
    assert "KeyError: 'customer_id'" in finding["error_lines"]
    assert finding["log_resource_uri"] == "mwaa://logs/env/etl/r1/load?try_number=1"
    links = [c for c in result.content if c.type == "resource_link"]
    assert [str(link.uri) for link in links] == [finding["log_resource_uri"]]
    assert any("rerun_failed_tasks" in step for step in data["next_steps"])
    assert notes == ["Reading the log of load"]


@pytest.mark.asyncio
async def test_diagnose_caps_logs_read_and_says_so(airflow):
    airflow(
        {
            ("GET", RUN_PATH): {"dag_run_id": "r1", "state": "failed"},
            ("GET", TIS_PATH): _tis(("a", "failed"), ("b", "failed"), ("c", "failed")),
            ("GET", f"{TIS_PATH}/a/logs/1"): {"content": "nothing useful"},
        }
    )
    result = await server.tools.diagnose_dag_run("env", "etl", "r1", max_tasks=1)
    assert [f["task_id"] for f in result["failed_tasks"]] == ["a"]
    assert result["unread_failed_task_ids"] == ["b", "c"]
    assert any("No error line" in s for s in result["next_steps"])
    assert any("2 more failed task(s)" in s for s in result["next_steps"])


@pytest.mark.asyncio
async def test_diagnose_reports_an_unreadable_log(airflow):
    airflow(
        {
            ("GET", RUN_PATH): {"dag_run_id": "r1", "state": "failed"},
            ("GET", TIS_PATH): _tis(("a", "failed")),
        }
    )
    result = await server.tools.diagnose_dag_run("env", "etl", "r1")
    assert result["failed_tasks"][0]["log_error"]
    assert any("could not be read" in s for s in result["next_steps"])


@pytest.mark.asyncio
async def test_diagnose_missing_run_is_a_tool_error(airflow):
    airflow({})
    async with Client(server.mcp) as client:
        result = await client.call_tool_mcp(
            "diagnose_dag_run", {"environment_name": "env", "dag_id": "etl", "dag_run_id": "r1"}
        )
    assert result.is_error is True


@pytest.mark.asyncio
async def test_fetch_all_pages_with_offset(airflow):
    rows = [{"dag_run_id": f"r{i}"} for i in range(250)]
    fake = airflow(
        {
            ("GET", "/dags/etl/dagRuns"): lambda q, _: {
                "dag_runs": rows[int(q["offset"][0]) : int(q["offset"][0]) + int(q["limit"][0])],
                "total_entries": len(rows),
            }
        }
    )
    result = await server.tools._fetch_all("env", "/dags/etl/dagRuns", "dag_runs", max_items=1000)
    assert len(result["dag_runs"]) == 250
    assert [c[2]["offset"] for c in fake.calls] == [["0"], ["100"], ["200"]]


def _clear_route(calls):
    def answer(_, body):
        calls.append(body)
        return {
            "task_instances": [
                {"task_id": "load", "dag_run_id": "r1", "map_index": -1},
                {"task_id": "report", "dag_run_id": "r1", "map_index": -1},
            ]
        }

    return answer


@pytest.mark.asyncio
async def test_rerun_dry_run_clears_nothing(airflow):
    bodies = []
    airflow(
        {
            ("GET", TIS_PATH): _tis(
                ("extract", "success"), ("load", "failed"), ("report", "upstream_failed")
            ),
            ("POST", "/dags/etl/clearTaskInstances"): _clear_route(bodies),
        }
    )
    async with Client(server.mcp) as client:
        result = await client.call_tool(
            "rerun_failed_tasks", {"environment_name": "env", "dag_id": "etl", "dag_run_id": "r1"}
        )
    data = result.structured_content
    assert data["dry_run"] is True
    assert data["failed_task_ids"] == ["load"]
    assert [ti["task_id"] for ti in data["task_instances"]] == ["load", "report"]
    (body,) = bodies
    assert body["dry_run"] is True
    assert body["task_ids"] == ["load"]
    assert body["dag_run_id"] == "r1"
    assert body["only_failed"] is True and body["include_downstream"] is True
    assert body["include_future"] is False and body["include_past"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["legacy", "auto"])
@pytest.mark.parametrize("action,applied", [("accept", True), ("decline", False)])
async def test_rerun_apply_asks_first(airflow, action, applied, mode):
    bodies = []
    airflow(
        {
            ("GET", TIS_PATH): _tis(("load", "failed")),
            ("POST", "/dags/etl/clearTaskInstances"): _clear_route(bodies),
        }
    )
    asked = []

    async def handler(message, response_type, params, context):
        asked.append(message)
        return ElicitResult(action=action, content={"value": True} if action == "accept" else None)

    async with Client(server.mcp, elicitation_handler=handler, mode=mode) as client:
        result = await client.call_tool_mcp(
            "rerun_failed_tasks",
            {"environment_name": "env", "dag_id": "etl", "dag_run_id": "r1", "dry_run": False},
        )
    assert "load, report" in asked[0] and "'etl'" in asked[0] and "'env'" in asked[0]
    # A 2026-07-28 retry runs the tool again, so it previews again before clearing.
    previews = [True] if mode == "legacy" else [True, True]
    assert [b["dry_run"] for b in bodies] == previews + ([False] if applied else [])
    assert result.is_error is (not applied)


@pytest.mark.asyncio
async def test_rerun_with_no_failed_tasks_does_nothing(airflow):
    fake = airflow({("GET", TIS_PATH): _tis(("load", "success"))})
    result = await server.rerun_failed_tasks(Mock(), "env", "etl", "r1", dry_run=False)
    assert result.failed_task_ids == [] and result.task_instances == []
    assert all(method == "GET" for method, *_ in fake.calls)


def test_rerun_is_a_destructive_write_tool():
    assert "rerun_failed_tasks" in server.WRITE_TOOLS


def _run(i, minutes):
    return {
        "dag_run_id": f"r{i}",
        "start_date": f"2026-01-{i + 1:02d}T00:00:00+00:00",
        "end_date": f"2026-01-{i + 1:02d}T00:{minutes:02d}:00+00:00",
    }


@pytest.mark.asyncio
async def test_find_slow_runs_flags_regressions_and_slow_tasks(airflow):
    runs = [_run(0, 30), _run(1, 11)] + [_run(i, 10) for i in range(2, 8)]
    routes = {("GET", "/dags/etl/dagRuns"): {"dag_runs": runs, "total_entries": len(runs)}}
    for i in range(8):
        slow = 1500 if i == 0 else 300
        routes[("GET", f"/dags/etl/dagRuns/r{i}/taskInstances")] = _tis(
            ("extract", "success", {"duration": 300.0}),
            ("transform", "success", {"duration": float(slow)}),
        )
    fake = airflow(routes)

    result = await server.tools.find_slow_runs("env", "etl", recent_runs=2, baseline_runs=6)

    assert result["baseline_run_count"] == 6
    assert result["baseline_median_seconds"] == 600.0
    assert [r["regressed"] for r in result["recent"]] == [True, False]
    (regression,) = result["regressions"]
    assert regression["dag_run_id"] == "r0" and regression["ratio_to_baseline"] == 3.0
    assert regression["slowest_tasks"] == [
        {
            "task_id": "transform",
            "duration_seconds": 1500.0,
            "baseline_median_seconds": 300.0,
            "added_seconds": 1200.0,
        }
    ]
    first = fake.calls[0][2]
    assert first["state"] == ["success"] and first["order_by"] == ["-start_date"]


@pytest.mark.asyncio
async def test_find_slow_runs_without_a_baseline(airflow):
    airflow({("GET", "/dags/etl/dagRuns"): {"dag_runs": [_run(0, 10)], "total_entries": 1}})
    result = await server.tools.find_slow_runs("env", "etl", recent_runs=5)
    assert result["baseline_median_seconds"] is None and result["note"]


@pytest.mark.asyncio
async def test_dag_changes_diffs_two_versions_on_airflow_3(airflow):
    sources = {"1": "a = 1\nb = 2\n", "2": "a = 1\nb = 3\nc = 4\n"}
    airflow(
        {
            ("GET", "/dags/etl/dagVersions"): {
                "dag_versions": [{"version_number": 2}, {"version_number": 1}]
            },
            ("GET", "/dags/etl/dagVersions/1"): {"version_number": 1, "bundle_version": "abc"},
            ("GET", "/dags/etl/dagVersions/2"): {"version_number": 2, "bundle_version": "def"},
            ("GET", "/dagSources/etl"): lambda q, _: {"content": sources[q["version_number"][0]]},
        }
    )
    async with Client(server.mcp) as client:
        result = await client.call_tool("dag_changes", {"environment_name": "env", "dag_id": "etl"})
    data = result.structured_content
    assert data["versions_supported"] is True
    diff = data["source_diff"]
    assert (diff["from_version"], diff["to_version"]) == (1, 2)
    assert (diff["added_lines"], diff["removed_lines"]) == (2, 1)
    assert "+c = 4" in diff["diff"]
    assert data["before"]["version"]["bundle_version"] == "abc"
    links = {str(c.uri) for c in result.content if c.type == "resource_link"}
    assert links == {
        "mwaa://dag_source/env/etl?version_number=1",
        "mwaa://dag_source/env/etl?version_number=2",
    }
    async with Client(server.mcp) as client:
        text = await client.read_resource("mwaa://dag_source/env/etl?version_number=2")
    assert text[0].text == sources["2"]


@pytest.mark.asyncio
async def test_dag_changes_uses_the_versions_of_two_runs(airflow):
    def tis(*ops):
        return {"task_instances": [{"task_id": t, "operator": o} for t, o in ops]}

    airflow(
        {
            ("GET", "/dags/etl/dagRuns/old"): {
                "dag_run_id": "old",
                "dag_versions": [{"version_number": 3}],
            },
            ("GET", "/dags/etl/dagRuns/new"): {
                "dag_run_id": "new",
                "dag_versions": [{"version_number": 3}, {"version_number": 5}],
            },
            ("GET", "/dags/etl/dagVersions"): {"dag_versions": [{"version_number": 5}]},
            ("GET", "/dagSources/etl"): {"content": "x"},
            ("GET", "/dags/etl/dagRuns/old/taskInstances"): tis(("a", "BashOperator")),
            ("GET", "/dags/etl/dagRuns/new/taskInstances"): tis(
                ("a", "PythonOperator"), ("b", "BashOperator")
            ),
        }
    )
    result = await server.tools.dag_changes("env", "etl", from_run_id="old", to_run_id="new")
    assert result["source_diff"]["from_version"] == 3
    assert result["source_diff"]["to_version"] == 5
    assert result["task_changes"] == {
        "added": ["b"],
        "removed": [],
        "operator_changed": [{"task_id": "a", "from": "BashOperator", "to": "PythonOperator"}],
    }


@pytest.mark.asyncio
async def test_dag_changes_on_airflow_2_compares_the_latest_two_runs(airflow):
    airflow(
        {
            ("GET", "/dags/etl/dagRuns"): {
                "dag_runs": [{"dag_run_id": "new"}, {"dag_run_id": "old"}]
            },
            ("GET", "/dags/etl/dagRuns/old/taskInstances"): {
                "task_instances": [{"task_id": "a", "operator": "X"}, {"task_id": "gone"}]
            },
            ("GET", "/dags/etl/dagRuns/new/taskInstances"): {
                "task_instances": [{"task_id": "a", "operator": "X"}]
            },
        }
    )
    result = await server.tools.dag_changes("env", "etl")
    assert result["versions_supported"] is False
    assert "Airflow 3.0" in result["notes"][0]
    assert result["before"]["dag_run_id"] == "old" and result["after"]["dag_run_id"] == "new"
    assert result["task_changes"]["removed"] == ["gone"]
    assert result["source_diff"] is None


@pytest.mark.asyncio
async def test_dag_changes_needs_both_run_ids(airflow):
    airflow({})
    result = await server.tools.dag_changes("env", "etl", from_run_id="old")
    assert "error" in result


@pytest.mark.asyncio
async def test_list_results_link_to_follow_up_resources(airflow):
    runs = [{"dag_run_id": f"r{i}"} for i in range(30)]
    airflow({("GET", "/dags/etl/dagRuns"): {"dag_runs": runs, "total_entries": 30}})
    async with Client(server.mcp) as client:
        result = await client.call_tool(
            "list_dag_runs", {"environment_name": "env", "dag_id": "etl"}
        )
    links = [str(c.uri) for c in result.content if c.type == "resource_link"]
    assert links == [result.structured_content["pagination"]["next_resource_uri"]]
    assert json.loads(result.content[0].text) == result.structured_content


@pytest.mark.asyncio
async def test_diagnose_reads_a_mapped_task_log_by_map_index(airflow):
    fake = airflow(
        {
            ("GET", RUN_PATH): {"dag_run_id": "r1", "state": "failed"},
            ("GET", TIS_PATH): _tis(("load", "failed", {"map_index": 2})),
            ("GET", f"{TIS_PATH}/load/logs/1"): {"content": TRACEBACK},
        }
    )
    result = await server.tools.diagnose_dag_run("env", "etl", "r1")
    (finding,) = result["failed_tasks"]
    assert "log_error" not in finding and finding["headline"]
    assert finding["log_resource_uri"].endswith("try_number=1&map_index=2")
    log_calls = [c for c in fake.calls if c[1].endswith("/logs/1")]
    assert log_calls and all(c[2] == {"map_index": ["2"]} for c in log_calls)


@pytest.mark.asyncio
async def test_diagnose_falls_back_to_the_previous_try_when_a_log_is_empty(airflow):
    airflow(
        {
            ("GET", RUN_PATH): {"dag_run_id": "r1", "state": "failed"},
            ("GET", TIS_PATH): _tis(("load", "failed", {"try_number": 2})),
            ("GET", f"{TIS_PATH}/load/logs/2"): {"content": ""},
            ("GET", f"{TIS_PATH}/load/logs/1"): {"content": TRACEBACK},
        }
    )
    result = await server.tools.diagnose_dag_run("env", "etl", "r1")
    assert result["failed_tasks"][0]["try_number"] == 1


@pytest.mark.asyncio
async def test_rerun_refuses_when_not_every_task_instance_was_read(airflow):
    airflow({("GET", TIS_PATH): {"task_instances": [], "total_entries": 9000}})
    result = await server.tools.failed_task_ids("env", "etl", "r1")
    assert "9000 task instances" in result["error"]


@pytest.mark.asyncio
async def test_find_slow_runs_progress_only_increases(airflow):
    runs = [_run(0, 30)] + [_run(i, 10) for i in range(1, 4)]
    routes = {("GET", "/dags/etl/dagRuns"): {"dag_runs": runs, "total_entries": 500}}
    for i in range(4):
        routes[("GET", f"/dags/etl/dagRuns/r{i}/taskInstances")] = _tis(
            ("t", "success", {"duration": 60.0})
        )
    airflow(routes)
    seen = []

    async def progress(done, total, message):
        seen.append((done, total))

    await server.tools.find_slow_runs("env", "etl", 1, 3, progress=progress)
    assert seen == [(0, 4), (1, 4), (2, 4), (3, 4)]


@pytest.mark.asyncio
async def test_find_slow_runs_surfaces_task_instance_errors(airflow):
    runs = [_run(0, 30), _run(1, 10)]
    airflow({("GET", "/dags/etl/dagRuns"): {"dag_runs": runs, "total_entries": 2}})
    result = await server.tools.find_slow_runs("env", "etl", 1, 1)
    assert "error" in result


@pytest.mark.asyncio
async def test_dag_changes_with_one_version_named_diffs_the_right_way(airflow):
    airflow(
        {
            ("GET", "/dags/etl/dagVersions"): {
                "dag_versions": [{"version_number": 5}, {"version_number": 4}]
            },
            ("GET", "/dagSources/etl"): lambda q, _: {"content": q["version_number"][0]},
            ("GET", "/dags/etl/dagVersions/2"): {"version_number": 2},
            ("GET", "/dags/etl/dagVersions/3"): {"version_number": 3},
        }
    )
    result = await server.tools.dag_changes("env", "etl", to_version=3)
    assert (result["source_diff"]["from_version"], result["source_diff"]["to_version"]) == (2, 3)

    result = await server.tools.dag_changes("env", "etl", from_version=4)
    assert (result["source_diff"]["from_version"], result["source_diff"]["to_version"]) == (4, 5)
    assert any("Version 4 could not be read" in n for n in result["notes"])
