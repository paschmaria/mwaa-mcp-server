"""MWAA MCP Server Tools - Implementation of MWAA operations."""

import asyncio
import difflib
import json
import logging
import os
import statistics
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional
from urllib.parse import quote

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from .log_summary import summarize_log
from .pagination import (
    DEFAULT_PAGE_SIZE,
    build_resource_uri,
    encode_log_resource_uri,
    extract_log_text,
    truncate_log_text,
    with_resource_link,
)

logger = logging.getLogger(__name__)

# Terminal task/run states considered "done failing" for diagnostic tools.
FAILURE_STATES = {"failed", "upstream_failed"}

DAG_RUN_TERMINAL_STATES = {"success", "failed"}
ENVIRONMENT_TRANSITIONAL_STATUSES = {
    "CREATING",
    "UPDATING",
    "DELETING",
    "ROLLING_BACK",
    "CREATING_SNAPSHOT",
    "PENDING",
    "MAINTENANCE",
}
MAX_WAIT_SECONDS = 3600
MIN_POLL_SECONDS = 5
# Airflow's default [api] maximum_page_limit.
API_PAGE_LIMIT = 100
DIFF_INLINE_LINES = 200
TASK_BASELINE_RUNS = 10


def _parse_time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _duration(run: Dict[str, Any]) -> Optional[float]:
    start, end = _parse_time(run.get("start_date")), _parse_time(run.get("end_date"))
    if start is None or end is None:
        return None
    return (end - start).total_seconds()


def _run_version(run: Dict[str, Any]) -> Optional[int]:
    """The newest DAG version a run used (Airflow 3 lists them on the run)."""
    numbers = [v.get("version_number") for v in run.get("dag_versions") or []]
    numbers = [n for n in numbers if isinstance(n, int)]
    return max(numbers) if numbers else None


# Called as progress(done, total, message); the server passes ctx.report_progress.
Progress = Callable[[float, Optional[float], Optional[str]], Awaitable[None]]


async def _report(
    progress: Optional[Progress], done: float, total: Optional[float], message: str
) -> None:
    if progress is not None:
        await progress(done, total, message)


async def _poll(
    fetch: Callable[[], Awaitable[Dict[str, Any]]],
    is_done: Callable[[Dict[str, Any]], bool],
    describe: Callable[[Dict[str, Any]], str],
    timeout_seconds: int,
    poll_interval_seconds: int,
    progress: Optional[Progress],
) -> Dict[str, Any]:
    """Call ``fetch`` until ``is_done`` or the timeout; report progress after every poll."""
    timeout = max(1, min(int(timeout_seconds), MAX_WAIT_SECONDS))
    interval = max(MIN_POLL_SECONDS, int(poll_interval_seconds))
    started = time.monotonic()
    polls = 0
    while True:
        latest = await fetch()
        polls += 1
        elapsed = time.monotonic() - started
        if "error" in latest:
            return latest
        done = is_done(latest)
        await _report(progress, min(elapsed, timeout), timeout, describe(latest))
        if done or elapsed >= timeout:
            return {
                "latest": latest,
                "finished": done,
                "timed_out": not done,
                "elapsed_seconds": round(elapsed, 1),
                "polls": polls,
                "timeout_seconds": timeout,
            }
        await asyncio.sleep(min(interval, max(0.0, timeout - elapsed)))


def _derive_execution_date(ti: Dict[str, Any]) -> str:
    """Return a YYYY-MM-DD string for the run this task instance belongs to.

    Airflow 3.x removed ``execution_date``/``logical_date`` from the task
    instance payload. Fall back to ``start_date`` and finally to parsing the
    timestamp out of the ``dag_run_id`` (e.g. ``scheduled__2026-05-22T...``
    or ``asset_triggered__2026-05-23T...``).
    """
    for key in ("logical_date", "execution_date", "start_date", "run_after"):
        v = ti.get(key)
        if isinstance(v, str) and len(v) >= 10:
            return v[:10]
    run_id = ti.get("dag_run_id") or ""
    if "__" in run_id:
        suffix = run_id.split("__", 1)[1]
        if len(suffix) >= 10 and suffix[4] == "-" and suffix[7] == "-":
            return suffix[:10]
    return ""


def _sanitize_mermaid_id(node_id: str) -> str:
    """Mermaid node IDs can't contain `.`, `-`, or spaces — replace with `_`."""
    return "".join(c if c.isalnum() else "_" for c in node_id)


def _build_mermaid(dag_id: str, nodes: List[Dict[str, Any]], edges: List[Dict[str, str]]) -> str:
    """Build a Mermaid `flowchart LR` string for a DAG's task graph."""
    lines = ["flowchart LR", f"  %% DAG: {dag_id}"]
    for n in nodes:
        nid = _sanitize_mermaid_id(n["id"])
        label = n["id"].replace('"', "'")
        op = n.get("operator") or ""
        suffix = f"\\n[{op}]" if op else ""
        lines.append(f'  {nid}["{label}{suffix}"]')
    for e in edges:
        a = _sanitize_mermaid_id(e["from"])
        b = _sanitize_mermaid_id(e["to"])
        lines.append(f"  {a} --> {b}")
    return "\n".join(lines)


# Single-character glyph per Airflow task instance state. Mirrors the colour
# palette used by ``ui://mwaa/run-heatmap`` so the text grid carries the same
# semantics. Anything not in this table falls through to ``?``.
_HEATMAP_GLYPHS = {
    "success": "✓",
    "failed": "✗",
    "upstream_failed": "↑",
    "skipped": "·",
    "running": "▶",
    "queued": "?",
    "deferred": "?",
    "scheduled": "?",
    "up_for_reschedule": "?",
    "up_for_retry": "?",
    "restarting": "▶",
    "removed": "·",
}


def _build_heatmap_text(
    task_ids: List[str],
    execution_dates: List[str],
    cells: List[Dict[str, Any]],
    max_task_id_len: int = 35,
) -> str:
    """Build an ASCII heatmap of (task_id × execution_date) states.

    Mirrors what the ``ui://mwaa/run-heatmap`` MCP App widget renders, for
    hosts without MCP Apps support — or as a fallback when the widget fails
    to render. Task IDs longer than ``max_task_id_len`` are truncated with
    an ellipsis. Missing cells (no run on that date for that task) render
    as blank.

    The output is deterministic given the same inputs so it round-trips
    cleanly through copy-paste, Slack snippets, Jira comments, etc.
    """
    if not task_ids or not execution_dates:
        return "(no runs in the requested window)"

    cell_index = {(c["task_id"], c["execution_date"]): c for c in cells}

    def truncate(tid: str) -> str:
        if len(tid) > max_task_id_len:
            return tid[: max_task_id_len - 1] + "…"
        return tid

    failed_count = sum(1 for c in cells if c.get("state") in ("failed", "upstream_failed"))

    # Each date renders as DD (2 chars) joined by single spaces. Each glyph
    # renders right-justified in 2 chars so it sits under the second digit
    # of its date — close enough alignment without exotic padding logic.
    date_hdr = " ".join(d[8:10] for d in execution_dates)
    header = f"{'Task'.ljust(max_task_id_len)}  {date_hdr}"

    rows: List[str] = []
    rows.append(f"{len(task_ids)} tasks × {len(execution_dates)} runs · {failed_count} failure(s)")
    rows.append("")
    rows.append(header)
    rows.append("-" * len(header))

    for tid in task_ids:
        glyphs: List[str] = []
        for d in execution_dates:
            cell = cell_index.get((tid, d))
            state = cell.get("state") if cell else None
            if state is None:
                glyphs.append(" ")
            else:
                glyphs.append(_HEATMAP_GLYPHS.get(state, "?"))
        glyph_str = " ".join(g.rjust(2) for g in glyphs)
        rows.append(f"{truncate(tid).ljust(max_task_id_len)}  {glyph_str}")

    rows.append("")
    rows.append("Legend: ✓ success  ✗ failed  ↑ upstream_failed  · skipped  ▶ running  ? other")
    return "\n".join(rows)


class MWAATools:
    """Tools for interacting with Amazon MWAA."""

    def __init__(self) -> None:
        """Initialize MWAA tools with AWS clients."""
        self.region = os.getenv("AWS_REGION", "us-east-1")
        readonly = os.getenv("MWAA_MCP_READONLY", "true").strip().lower()
        self.readonly = readonly not in ("false", "0", "no", "off")

        self.mwaa_client = boto3.client("mwaa", region_name=self.region)

        logger.info("Initialized MWAA tools for region: %s", self.region)
        if self.readonly:
            logger.info("Running in read-only mode")

    def _check_readonly(self, operation: str) -> None:
        """Check if operation is allowed in read-only mode."""
        if self.readonly:
            raise PermissionError(f"Operation '{operation}' not allowed in read-only mode")

    def _invoke_airflow_api(
        self, environment_name: str, method: str, path: str, **kwargs: Any
    ) -> Dict[str, Any]:
        """Invoke Airflow REST API using MWAA client."""
        try:
            params: Dict[str, Any] = {
                "Name": environment_name,
                "Method": method.upper(),
                "Path": path,
            }

            if "params" in kwargs:
                from urllib.parse import quote as _q

                pairs: List[str] = []
                for k, v in kwargs["params"].items():
                    if v is None:
                        continue
                    # Coerce simple string -> typed value so Airflow's strict
                    # validators (especially Airflow 3) accept it.
                    if isinstance(v, str) and v.isdigit():
                        v = int(v)
                    elif isinstance(v, str) and v.lower() in ("true", "false"):
                        v = v.lower() == "true"
                    elif isinstance(v, str) and v.startswith("[") and v.endswith("]"):
                        try:
                            v = json.loads(v)
                        except json.JSONDecodeError:
                            pass
                    # Lists must be emitted as repeated params (`state=a&state=b`),
                    # not as the str() of a Python list.
                    if isinstance(v, (list, tuple)):
                        for item in v:
                            pairs.append(f"{_q(str(k))}={_q(str(item))}")
                    elif isinstance(v, bool):
                        pairs.append(f"{_q(str(k))}={'true' if v else 'false'}")
                    else:
                        pairs.append(f"{_q(str(k))}={_q(str(v))}")

                if pairs:
                    params["Path"] = f"{path}?{'&'.join(pairs)}"

            if "json_data" in kwargs:
                params["Body"] = json.dumps(kwargs["json_data"])

            response = self.mwaa_client.invoke_rest_api(**params)
            return response

        except ClientError as e:
            # MWAA's RestApiClientException / RestApiServerException are
            # ClientError subclasses. The boto wrapper's str() is often empty
            # (e.g. "An error occurred (RestApiClientException) ... : ").
            # The actual diagnostic info lives in e.response — surface the
            # HTTP status code from Airflow and any response body so callers
            # can see what really failed (404 for a removed endpoint, 422 for
            # a bad param, etc.) instead of getting an opaque empty error.
            err_info = e.response.get("Error") or {}
            err_code = err_info.get("Code")
            err_msg = err_info.get("Message") or ""
            rest_status = e.response.get("RestApiStatusCode")
            rest_body = e.response.get("RestApiResponse")
            logger.error(
                "Error invoking Airflow API %s %s: code=%s msg=%s status=%s body=%s",
                method,
                path,
                err_code,
                err_msg,
                rest_status,
                rest_body,
            )
            return {
                "error": err_msg or str(e),
                "error_code": err_code,
                "rest_api_status_code": rest_status,
                "rest_api_response": rest_body,
            }
        except Exception as e:
            logger.error("Error invoking Airflow API %s %s: %s", method, path, e)
            return {"error": str(e)}

    # Environment Management Methods
    async def list_environments(
        self, max_results: Optional[int] = None, progress: Optional[Progress] = None
    ) -> Dict[str, Any]:
        """List MWAA environments."""
        try:
            kwargs: Dict[str, Any] = {}
            if max_results:
                kwargs["MaxResults"] = min(max_results, 25)

            response = self.mwaa_client.list_environments(**kwargs)

            names = response.get("Environments", [])
            environments = []
            for done, env_name in enumerate(names):
                await _report(progress, done, len(names), f"Describing {env_name}")
                try:
                    env_details = await self.get_environment(env_name)
                    environments.append(
                        {
                            "Name": env_name,
                            "Status": env_details.get("Environment", {}).get("Status"),
                            "Arn": env_details.get("Environment", {}).get("Arn"),
                            "CreatedAt": env_details.get("Environment", {}).get("CreatedAt"),
                        }
                    )
                except Exception as e:
                    logger.error("Error getting details for environment %s: %s", env_name, e)
                    environments.append(
                        {
                            "Name": env_name,
                            "Status": "ERROR",
                            "Error": str(e),
                        }
                    )

            return {
                "Environments": environments,
                "NextToken": response.get("NextToken"),
            }

        except (ClientError, BotoCoreError) as e:
            logger.error("Error listing environments: %s", e)
            return {"error": str(e)}

    async def get_environment(self, name: str) -> Dict[str, Any]:
        """Get environment details."""
        try:
            response = self.mwaa_client.get_environment(Name=name)

            env = response.get("Environment", {})
            if "CreatedAt" in env:
                env["CreatedAt"] = env["CreatedAt"].isoformat()
            if "LastUpdate" in env and "CreatedAt" in env["LastUpdate"]:
                env["LastUpdate"]["CreatedAt"] = env["LastUpdate"]["CreatedAt"].isoformat()

            return {"Environment": env}

        except (ClientError, BotoCoreError) as e:
            logger.error("Error getting environment %s: %s", name, e)
            return {"error": str(e)}

    async def wait_for_environment(
        self,
        name: str,
        timeout_seconds: int = 1800,
        poll_interval_seconds: int = 30,
        progress: Optional[Progress] = None,
    ) -> Dict[str, Any]:
        """Poll an environment until its status settles (or it is gone) or the timeout."""

        async def fetch() -> Dict[str, Any]:
            result = await self.get_environment(name)
            if "ResourceNotFoundException" in str(result.get("error", "")):
                return {"Environment": {"Name": name, "Status": "DELETED"}}
            return result

        def status(r: Dict[str, Any]) -> str:
            return str(r["Environment"].get("Status"))

        polled = await _poll(
            fetch,
            lambda r: status(r) not in ENVIRONMENT_TRANSITIONAL_STATUSES,
            lambda r: f"{name}: {status(r)}",
            timeout_seconds,
            poll_interval_seconds,
            progress,
        )
        if "error" in polled:
            return polled
        env = polled.pop("latest")["Environment"]
        return {"name": name, "status": env.get("Status"), **polled, "environment": env}

    async def create_environment(self, **kwargs: Any) -> Dict[str, Any]:
        """Create a new MWAA environment."""
        self._check_readonly("create_environment")

        try:
            params = {k: v for k, v in kwargs.items() if v is not None}

            boto_params: Dict[str, Any] = {}
            param_mapping = {
                "name": "Name",
                "dag_s3_path": "DagS3Path",
                "execution_role_arn": "ExecutionRoleArn",
                "network_configuration": "NetworkConfiguration",
                "source_bucket_arn": "SourceBucketArn",
                "airflow_version": "AirflowVersion",
                "environment_class": "EnvironmentClass",
                "max_workers": "MaxWorkers",
                "min_workers": "MinWorkers",
                "schedulers": "Schedulers",
                "webserver_access_mode": "WebserverAccessMode",
                "weekly_maintenance_window_start": "WeeklyMaintenanceWindowStart",
                "tags": "Tags",
                "airflow_configuration_options": "AirflowConfigurationOptions",
                "logging_configuration": "LoggingConfiguration",
                "requirements_s3_path": "RequirementsS3Path",
                "plugins_s3_path": "PluginsS3Path",
                "startup_script_s3_path": "StartupScriptS3Path",
            }

            for snake_key, value in params.items():
                if snake_key in param_mapping:
                    boto_params[param_mapping[snake_key]] = value

            response = self.mwaa_client.create_environment(**boto_params)
            return {"Arn": response["Arn"]}

        except (ClientError, BotoCoreError) as e:
            logger.error("Error creating environment: %s", e)
            return {"error": str(e)}

    async def update_environment(self, **kwargs: Any) -> Dict[str, Any]:
        """Update an existing MWAA environment."""
        self._check_readonly("update_environment")

        try:
            params = {k: v for k, v in kwargs.items() if v is not None}

            boto_params: Dict[str, Any] = {}
            param_mapping = {
                "name": "Name",
                "dag_s3_path": "DagS3Path",
                "execution_role_arn": "ExecutionRoleArn",
                "network_configuration": "NetworkConfiguration",
                "source_bucket_arn": "SourceBucketArn",
                "airflow_version": "AirflowVersion",
                "environment_class": "EnvironmentClass",
                "max_workers": "MaxWorkers",
                "min_workers": "MinWorkers",
                "schedulers": "Schedulers",
                "webserver_access_mode": "WebserverAccessMode",
                "weekly_maintenance_window_start": "WeeklyMaintenanceWindowStart",
                "airflow_configuration_options": "AirflowConfigurationOptions",
                "logging_configuration": "LoggingConfiguration",
                "requirements_s3_path": "RequirementsS3Path",
                "plugins_s3_path": "PluginsS3Path",
                "startup_script_s3_path": "StartupScriptS3Path",
            }

            for snake_key, value in params.items():
                if snake_key in param_mapping:
                    boto_params[param_mapping[snake_key]] = value

            response = self.mwaa_client.update_environment(**boto_params)
            return {"Arn": response["Arn"]}

        except (ClientError, BotoCoreError) as e:
            logger.error("Error updating environment: %s", e)
            return {"error": str(e)}

    async def delete_environment(self, name: str) -> Dict[str, Any]:
        """Delete an existing MWAA environment."""
        self._check_readonly("delete_environment")

        try:
            self.mwaa_client.delete_environment(Name=name)
            return {"message": f"Environment {name} deleted successfully"}

        except (ClientError, BotoCoreError) as e:
            logger.error("Error deleting environment %s: %s", name, e)
            return {"error": str(e)}

    async def create_cli_token(self, name: str) -> Dict[str, Any]:
        """Create a CLI token for the environment."""
        self._check_readonly("create_cli_token")
        try:
            response = self.mwaa_client.create_cli_token(Name=name)
            return {
                "CliToken": response["CliToken"],
                "WebServerHostname": response["WebServerHostname"],
            }

        except (ClientError, BotoCoreError) as e:
            logger.error("Error creating CLI token for %s: %s", name, e)
            return {"error": str(e)}

    async def create_web_login_token(self, name: str) -> Dict[str, Any]:
        """Create a web login token for the environment."""
        self._check_readonly("create_web_login_token")
        try:
            response = self.mwaa_client.create_web_login_token(Name=name)
            return {
                "WebToken": response["WebToken"],
                "WebServerHostname": response["WebServerHostname"],
                "IamIdentity": response["IamIdentity"],
            }

        except (ClientError, BotoCoreError) as e:
            logger.error("Error creating web login token for %s: %s", name, e)
            return {"error": str(e)}

    # Airflow API Methods
    async def list_dags(
        self,
        environment_name: str,
        limit: Optional[int] = 100,
        offset: Optional[int] = 0,
        tags: Optional[List[str]] = None,
        dag_id_pattern: Optional[str] = None,
        only_active: Optional[bool] = True,
    ) -> Dict[str, Any]:
        """List DAGs via Airflow API."""
        params: Dict[str, Any] = {
            "limit": limit,
            "offset": offset,
            "only_active": only_active,
        }

        if tags:
            params["tags"] = ",".join(tags)
        if dag_id_pattern:
            params["dag_id_pattern"] = dag_id_pattern

        return self._invoke_airflow_api(environment_name, "GET", "/dags", params=params)

    async def get_dag(self, environment_name: str, dag_id: str) -> Dict[str, Any]:
        """Get DAG details via Airflow API."""
        return self._invoke_airflow_api(environment_name, "GET", f"/dags/{dag_id}")

    async def get_dag_source(
        self,
        environment_name: str,
        dag_id: str,
        version_number: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Get DAG source code via Airflow API.

        Airflow 3.x's ``GET /dagSources/{dag_id}`` takes the dag_id as the
        path parameter (not a ``file_token`` despite the stale upstream
        docstring) and accepts an optional ``version_number`` query param.
        When ``version_number`` is omitted, Airflow returns the latest
        version (``DagVersion.get_version`` orders by id desc and limits
        to 1).
        """
        params: Dict[str, Any] = {}
        if version_number is not None:
            params["version_number"] = version_number
        return self._invoke_airflow_api(
            environment_name,
            "GET",
            f"/dagSources/{dag_id}",
            params=params,
        )

    async def trigger_dag_run(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: Optional[str] = None,
        conf: Optional[Dict[str, Any]] = None,
        note: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Trigger a DAG run via Airflow API."""
        self._check_readonly("trigger_dag_run")

        data: Dict[str, Any] = {}

        if dag_run_id:
            data["dag_run_id"] = dag_run_id
        else:
            data["dag_run_id"] = f"manual__{datetime.now(timezone.utc).isoformat()}"

        if conf:
            data["conf"] = conf
        if note:
            data["note"] = note

        return self._invoke_airflow_api(
            environment_name, "POST", f"/dags/{dag_id}/dagRuns", json_data=data
        )

    async def clear_task_instances(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: str,
        task_ids: List[str],
        include_downstream: bool = False,
        include_upstream: bool = False,
        include_future: bool = False,
        include_past: bool = False,
        only_failed: bool = True,
        reset_dag_runs: bool = True,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """Clear task instances of one DAG run via Airflow API."""
        self._check_readonly("clear_task_instances")
        if not task_ids:
            raise ValueError("task_ids must name at least one task to clear")

        data: Dict[str, Any] = {
            "dry_run": dry_run,
            "dag_run_id": dag_run_id,
            "task_ids": task_ids,
            "include_downstream": include_downstream,
            "include_upstream": include_upstream,
            "include_future": include_future,
            "include_past": include_past,
            "only_failed": only_failed,
            "reset_dag_runs": reset_dag_runs,
        }
        return self._invoke_airflow_api(
            environment_name, "POST", f"/dags/{dag_id}/clearTaskInstances", json_data=data
        )

    async def get_dag_run(
        self, environment_name: str, dag_id: str, dag_run_id: str
    ) -> Dict[str, Any]:
        """Get DAG run details via Airflow API."""
        return self._invoke_airflow_api(
            environment_name, "GET", f"/dags/{dag_id}/dagRuns/{dag_run_id}"
        )

    async def wait_for_dag_run(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: str,
        timeout_seconds: int = 600,
        poll_interval_seconds: int = 15,
        progress: Optional[Progress] = None,
    ) -> Dict[str, Any]:
        """Poll a DAG run until it succeeds or fails, or the timeout."""

        async def fetch() -> Dict[str, Any]:
            return await self.get_dag_run(environment_name, dag_id, dag_run_id)

        def state(r: Dict[str, Any]) -> str:
            return str((r.get("RestApiResponse") or {}).get("state"))

        polled = await _poll(
            fetch,
            lambda r: state(r) in DAG_RUN_TERMINAL_STATES,
            lambda r: f"{dag_id} {dag_run_id}: {state(r)}",
            timeout_seconds,
            poll_interval_seconds,
            progress,
        )
        if "error" in polled:
            return polled
        run = polled.pop("latest").get("RestApiResponse") or {}
        return {
            "dag_id": dag_id,
            "dag_run_id": dag_run_id,
            "state": run.get("state"),
            **polled,
            "dag_run": run,
        }

    async def list_dag_runs(
        self,
        environment_name: str,
        dag_id: str,
        limit: Optional[int] = 100,
        state: Optional[List[str]] = None,
        execution_date_gte: Optional[str] = None,
        execution_date_lte: Optional[str] = None,
        order_by: Optional[str] = "-start_date",
        page: int = 1,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> Dict[str, Any]:
        """List DAG runs via Airflow API.

        Defaults to newest-first via ``order_by="-start_date"`` and returns a
        paginated envelope with a follow-up ``next_resource_uri`` instead of
        dumping every run.
        """
        params: Dict[str, Any] = {"limit": limit}
        if state:
            params["state"] = state
        if execution_date_gte:
            params["execution_date_gte"] = execution_date_gte
        if execution_date_lte:
            params["execution_date_lte"] = execution_date_lte
        if order_by:
            params["order_by"] = order_by

        raw = self._invoke_airflow_api(
            environment_name, "GET", f"/dags/{dag_id}/dagRuns", params=params
        )
        if "error" in raw:
            return raw

        runs = (raw.get("RestApiResponse") or {}).get("dag_runs", []) or []
        total = (raw.get("RestApiResponse") or {}).get("total_entries", len(runs))

        return with_resource_link(
            summary={
                "dag_id": dag_id,
                "environment_name": environment_name,
                "total_entries_reported_by_airflow": total,
                "order_by": order_by,
                "filters": {
                    "state": state,
                    "execution_date_gte": execution_date_gte,
                    "execution_date_lte": execution_date_lte,
                },
            },
            items=runs,
            page=page,
            page_size=page_size,
            resource_path=f"dag_runs/{environment_name}/{dag_id}",
            resource_params={
                "limit": limit,
                "order_by": order_by,
                "state": state,
                "execution_date_gte": execution_date_gte,
                "execution_date_lte": execution_date_lte,
            },
            item_key="dag_runs",
        )

    async def get_task_instance(
        self, environment_name: str, dag_id: str, dag_run_id: str, task_id: str
    ) -> Dict[str, Any]:
        """Get task instance details via Airflow API."""
        return self._invoke_airflow_api(
            environment_name,
            "GET",
            f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        )

    async def get_task_logs(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        task_try_number: Optional[int] = None,
        full: bool = False,
        map_index: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Get task logs via Airflow API.

        Returns head+tail of the log inline by default plus a ``resource_uri``
        pointing at the full body. Pass ``full=True`` to bypass truncation —
        the resource handler uses this path.
        """
        if task_try_number is None:
            task_try_number = 1

        endpoint = (
            f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{task_try_number}"
        )
        mapped = map_index is not None and map_index >= 0
        extra = {"params": {"map_index": map_index}} if mapped else {}
        raw = self._invoke_airflow_api(environment_name, "GET", endpoint, **extra)
        if "error" in raw:
            return raw

        log_text = extract_log_text(raw)
        if full:
            return {"log_text": log_text, "total_lines": len(log_text.splitlines())}

        body, meta = truncate_log_text(log_text)
        return {
            "summary": {
                "dag_id": dag_id,
                "dag_run_id": dag_run_id,
                "task_id": task_id,
                "task_try_number": task_try_number,
                **({"map_index": map_index} if mapped else {}),
                **meta,
            },
            "log_text": body,
            "resource_uri": encode_log_resource_uri(
                environment_name, dag_id, dag_run_id, task_id, task_try_number, map_index
            ),
        }

    async def get_dag_run_heatmap(
        self,
        environment_name: str,
        dag_id: str,
        days: int = 14,
    ) -> Dict[str, Any]:
        """Build a (task_id × execution_date) heatmap of run states.

        Pulls task instances for the DAG over the last ``days`` window via
        the batch endpoint, collapses to one cell per
        ``(task_id, execution_date)`` (taking the most recent try), and
        returns:

        - ``task_ids``: deduped, alphabetically ordered
        - ``execution_dates``: deduped, ascending ISO dates
        - ``cells``: [{task_id, execution_date, state, dag_run_id, ...}]
        - ``text_grid``: pre-rendered ASCII heatmap (single-char glyphs per
          state), matching what the ``ui://mwaa/run-heatmap`` widget shows.
          Hosts without MCP Apps and LLMs reading the structured payload
          both get a usable view without re-deriving it from ``cells``.

        Hosts with MCP Apps support render this as a clickable grid; text
        hosts can read ``text_grid`` or scan ``cells`` directly.
        """
        # Airflow's REST API wants ISO with 'Z' (not '+00:00') and without
        # microseconds — match its examples.
        cutoff = (
            (datetime.now(timezone.utc) - timedelta(days=days))
            .replace(microsecond=0)
            .strftime("%Y-%m-%dT%H:%M:%SZ")
        )

        # Fetch with a high limit; this endpoint returns up to 1000 per page.
        # Airflow 3 removed execution_date/logical_date from task instances —
        # use start_date_gte and derive the calendar date from start_date or
        # the run id prefix.
        params: Dict[str, Any] = {
            "limit": 1000,
            "start_date_gte": cutoff,
        }
        endpoint = f"/dags/{dag_id}/dagRuns/~/taskInstances"
        raw = self._invoke_airflow_api(environment_name, "GET", endpoint, params=params)
        if "error" in raw:
            return raw

        body = raw.get("RestApiResponse") or {}
        instances = body.get("task_instances", []) or []

        # Airflow's batch task-instances endpoint silently ignores
        # ``start_date_gte`` (same bug class as list_recent_failures).
        # Without a client-side filter the heatmap returns the full
        # history of the DAG instead of the requested window — e.g.
        # ``days=7`` came back with cells from three months ago.
        # ``_derive_execution_date`` is used rather than ``start_date``
        # because failed-before-start task instances (queued -> failed)
        # have null start_date and would be excluded entirely; the
        # helper falls back to logical_date / run_after / parsing the
        # dag_run_id prefix.
        cutoff_date = cutoff[:10]  # "YYYY-MM-DD"
        instances = [ti for ti in instances if _derive_execution_date(ti) >= cutoff_date]

        # Collapse to most-recent-try per (task_id, execution_date).
        best: Dict[tuple, Dict[str, Any]] = {}
        for ti in instances:
            tid = ti.get("task_id")
            if not tid:
                continue
            exec_date = _derive_execution_date(ti)
            if not exec_date:
                continue
            key = (tid, exec_date)
            try_no = ti.get("try_number") or 0
            existing = best.get(key)
            if existing is None or (existing.get("try_number") or 0) < try_no:
                best[key] = ti

        cells: List[Dict[str, Any]] = []
        for (tid, exec_date), ti in best.items():
            cells.append(
                {
                    "task_id": tid,
                    "execution_date": exec_date,
                    "state": ti.get("state"),
                    "dag_run_id": ti.get("dag_run_id"),
                    "try_number": ti.get("try_number"),
                    "duration": ti.get("duration"),
                }
            )

        task_ids = sorted({c["task_id"] for c in cells})
        execution_dates = sorted({c["execution_date"] for c in cells})

        return {
            "summary": {
                "environment_name": environment_name,
                "dag_id": dag_id,
                "days": days,
                "task_count": len(task_ids),
                "run_date_count": len(execution_dates),
                "cell_count": len(cells),
                "client_filtered_cutoff_date": cutoff_date,
            },
            "task_ids": task_ids,
            "execution_dates": execution_dates,
            "cells": cells,
            "text_grid": _build_heatmap_text(task_ids, execution_dates, cells),
        }

    async def get_dag_graph(
        self,
        environment_name: str,
        dag_id: str,
    ) -> Dict[str, Any]:
        """Return the task dependency graph of a DAG.

        Pulls Airflow's ``/dags/{dag_id}/tasks`` (each task carries
        ``downstream_task_ids``), then builds:

        - ``nodes``: [{id, operator, trigger_rule, retries, ...}]
        - ``edges``: [{from, to}]
        - ``mermaid``: a ``flowchart LR`` string for quick text rendering

        The graph is also wrapped in ``meta.ui`` pointing at the
        ``ui://mwaa/dag-graph`` MCP App, so hosts that support it render an
        interactive view automatically.
        """
        raw = self._invoke_airflow_api(environment_name, "GET", f"/dags/{dag_id}/tasks")
        if "error" in raw:
            return raw

        body = raw.get("RestApiResponse") or {}
        tasks = body.get("tasks", []) or []

        nodes: List[Dict[str, Any]] = []
        edges: List[Dict[str, str]] = []
        for t in tasks:
            tid = t.get("task_id")
            if not tid:
                continue
            nodes.append(
                {
                    "id": tid,
                    "operator": t.get("class_ref", {}).get("class_name") or t.get("operator_name"),
                    "trigger_rule": t.get("trigger_rule"),
                    "retries": t.get("retries"),
                    "pool": t.get("pool"),
                    "depends_on_past": t.get("depends_on_past"),
                }
            )
            for ds in t.get("downstream_task_ids", []) or []:
                edges.append({"from": tid, "to": ds})

        mermaid = _build_mermaid(dag_id, nodes, edges)
        return {
            "summary": {
                "environment_name": environment_name,
                "dag_id": dag_id,
                "node_count": len(nodes),
                "edge_count": len(edges),
            },
            "nodes": nodes,
            "edges": edges,
            "mermaid": mermaid,
        }

    async def list_recent_failures(
        self,
        environment_name: str,
        dag_id: Optional[str] = None,
        days: int = 7,
        limit: int = 50,
        include_upstream_failed: bool = True,
    ) -> Dict[str, Any]:
        """Newest-first list of failed DAG runs (and optionally task instances).

        If ``dag_id`` is given, returns the most recent failed runs of that
        DAG. If ``dag_id`` is omitted, returns the most recent failed task
        instances across all DAGs in the environment — useful for "what
        broke overnight?" type questions.

        Both modes always sort newest-first.
        """
        cutoff = (
            (datetime.now(timezone.utc) - timedelta(days=days))
            .replace(microsecond=0)
            .strftime("%Y-%m-%dT%H:%M:%SZ")
        )

        if dag_id:
            # DAG runs only have ``failed`` — ``upstream_failed`` is a task
            # instance state and Airflow's validator rejects it here.
            #
            # Airflow's REST API silently ignores execution_date_gte on this
            # endpoint, so we send it (in case behavior changes) AND apply a
            # client-side filter on start_date below.
            result = await self.list_dag_runs(
                environment_name=environment_name,
                dag_id=dag_id,
                limit=limit,
                state=["failed"],
                execution_date_gte=cutoff,
                order_by="-start_date",
                page=1,
                page_size=min(limit, DEFAULT_PAGE_SIZE),
            )
            if "error" in result:
                return result
            runs = result.get("dag_runs", []) or []
            filtered = [r for r in runs if (r.get("start_date") or "") >= cutoff]
            result["dag_runs"] = filtered
            summary = result.get("summary") or {}
            summary["client_filtered_cutoff"] = cutoff
            summary["client_filtered_count"] = len(filtered)
            result["summary"] = summary
            return result

        ti_states = ["failed"]
        if include_upstream_failed:
            ti_states.append("upstream_failed")
        # ``order_by=-start_date`` is now passed server-side so Airflow
        # returns the recent rows first. Without it the batch endpoint
        # defaulted to oldest-first and we never saw recent failures
        # when the env had a long failure history. The client-side
        # filter+sort below stays as belt-and-braces for Airflow versions
        # that ignore order_by here.
        result = await self.list_task_instances(
            environment_name=environment_name,
            start_date_gte=cutoff,
            state=ti_states,
            order_by="-start_date",
            limit=limit,
            page=1,
            page_size=min(limit, DEFAULT_PAGE_SIZE),
        )
        if "error" in result:
            return result

        # Without client-side handling, the "most recent failures in the last N days"
        # contract is broken — callers got months-old failures instead of
        # the recent ones they asked for. Filter + sort here so the surface
        # behavior matches the docstring.
        tis = result.get("task_instances", []) or []
        tis = [t for t in tis if (t.get("start_date") or "") >= cutoff]
        tis.sort(key=lambda t: t.get("start_date") or "", reverse=True)
        result["task_instances"] = tis
        summary = result.get("summary") or {}
        summary["client_filtered_cutoff"] = cutoff
        summary["client_filtered_count"] = len(tis)
        summary["client_sorted"] = "start_date desc"
        result["summary"] = summary
        return result

    async def summarize_task_failure(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        task_try_number: Optional[int] = None,
        context_lines: int = 4,
        map_index: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Fetch a task's log and return the lines that explain the failure.

        Runs framework-agnostic heuristic matchers (Python tracebacks/
        exceptions, Airflow "Task failed" markers, non-zero exit codes) and
        returns matched lines with surrounding context plus a headline
        synopsis. Returns:

            {
              "summary": {...},                   # echo of the request args
              "headline": "...",                  # one-line synopsis
              "python_exceptions": [...],         # each with line_no + context
              "python_tracebacks": [...],
              "airflow_task_failures": [...],
              "non_zero_exits": [...],
              "total_lines": int,
              "resource_uri": "mwaa://logs/...",  # full log if needed
            }
        """
        log_resp = await self.get_task_logs(
            environment_name,
            dag_id,
            dag_run_id,
            task_id,
            task_try_number,
            full=True,
            map_index=map_index,
        )
        if "error" in log_resp:
            return log_resp

        log_text = str(log_resp.get("log_text", ""))
        summary = summarize_log(log_text, context_lines=context_lines)

        return {
            "summary": {
                "dag_id": dag_id,
                "dag_run_id": dag_run_id,
                "task_id": task_id,
                "task_try_number": task_try_number,
            },
            **summary.to_dict(),
            "resource_uri": encode_log_resource_uri(
                environment_name, dag_id, dag_run_id, task_id, task_try_number, map_index
            ),
        }

    async def list_task_instances(
        self,
        environment_name: str,
        dag_id: Optional[str] = None,
        dag_run_id: Optional[str] = None,
        start_date_gte: Optional[str] = None,
        start_date_lte: Optional[str] = None,
        end_date_gte: Optional[str] = None,
        end_date_lte: Optional[str] = None,
        execution_date_gte: Optional[str] = None,
        execution_date_lte: Optional[str] = None,
        state: Optional[List[str]] = None,
        pool: Optional[str] = None,
        queue: Optional[str] = None,
        duration_gte: Optional[float] = None,
        duration_lte: Optional[float] = None,
        order_by: Optional[str] = "-start_date",
        limit: Optional[int] = 100,
        offset: Optional[int] = 0,
        page: int = 1,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> Dict[str, Any]:
        """List task instances across DAGs with flexible filtering via Airflow API.

        Uses the batch task instances endpoint which supports wildcards:
        - dag_id='~' means all DAGs
        - dag_run_id='~' means all DAG runs

        This enables time-range queries to find all tasks running in a specific window.

        Defaults to ``order_by="-start_date"`` (newest first). Airflow's
        batch endpoint defaults to oldest-first when no ``order_by`` is
        passed, which made "what failed recently?" queries return months-old
        rows because they're earlier in the result set.
        """
        # Use wildcards if not specified
        dag_path = dag_id if dag_id else "~"
        run_path = dag_run_id if dag_run_id else "~"

        params: Dict[str, Any] = {
            "limit": limit,
            "offset": offset,
        }

        # Time-based filters
        if start_date_gte:
            params["start_date_gte"] = start_date_gte
        if start_date_lte:
            params["start_date_lte"] = start_date_lte
        if end_date_gte:
            params["end_date_gte"] = end_date_gte
        if end_date_lte:
            params["end_date_lte"] = end_date_lte
        if execution_date_gte:
            params["execution_date_gte"] = execution_date_gte
        if execution_date_lte:
            params["execution_date_lte"] = execution_date_lte

        # State and resource filters
        if state:
            params["state"] = state
        if pool:
            params["pool"] = pool
        if queue:
            params["queue"] = queue

        # Duration filters
        if duration_gte is not None:
            params["duration_gte"] = duration_gte
        if duration_lte is not None:
            params["duration_lte"] = duration_lte

        # Order: newest-first by default so callers don't have to walk
        # pages of oldest rows to find the recent ones.
        if order_by:
            params["order_by"] = order_by

        endpoint = f"/dags/{dag_path}/dagRuns/{run_path}/taskInstances"
        raw = self._invoke_airflow_api(environment_name, "GET", endpoint, params=params)
        if "error" in raw:
            return raw

        body = raw.get("RestApiResponse") or {}
        instances = body.get("task_instances", []) or []
        total = body.get("total_entries", len(instances))

        return with_resource_link(
            summary={
                "environment_name": environment_name,
                "dag_id": dag_id,
                "dag_run_id": dag_run_id,
                "total_entries_reported_by_airflow": total,
                "order_by": order_by,
                "filters": {
                    "state": state,
                    "start_date_gte": start_date_gte,
                    "start_date_lte": start_date_lte,
                    "end_date_gte": end_date_gte,
                    "end_date_lte": end_date_lte,
                    "execution_date_gte": execution_date_gte,
                    "execution_date_lte": execution_date_lte,
                    "pool": pool,
                    "queue": queue,
                    "duration_gte": duration_gte,
                    "duration_lte": duration_lte,
                },
            },
            items=instances,
            page=page,
            page_size=page_size,
            resource_path=f"task_instances/{environment_name}/{dag_path}/{run_path}",
            resource_params={
                "limit": limit,
                "offset": offset,
                "state": state,
                "start_date_gte": start_date_gte,
                "start_date_lte": start_date_lte,
                "end_date_gte": end_date_gte,
                "end_date_lte": end_date_lte,
                "execution_date_gte": execution_date_gte,
                "execution_date_lte": execution_date_lte,
                "pool": pool,
                "queue": queue,
                "duration_gte": duration_gte,
                "duration_lte": duration_lte,
                "order_by": order_by,
            },
            item_key="task_instances",
        )

    async def _fetch_all(
        self,
        environment_name: str,
        path: str,
        key: str,
        params: Optional[Dict[str, Any]] = None,
        max_items: int = 5000,
        progress: Optional[Progress] = None,
    ) -> Dict[str, Any]:
        """Page through an Airflow list endpoint with limit/offset, up to ``max_items``."""
        items: List[Dict[str, Any]] = []
        total: Optional[int] = None
        while len(items) < max_items:
            limit = min(API_PAGE_LIMIT, max_items - len(items))
            page_params = {**(params or {}), "limit": limit, "offset": len(items)}
            raw = self._invoke_airflow_api(environment_name, "GET", path, params=page_params)
            if "error" in raw:
                return raw
            body = raw.get("RestApiResponse") or {}
            page = body.get(key) or []
            total = body.get("total_entries", total)
            items.extend(page)
            wanted = max_items if total is None else min(total, max_items)
            await _report(progress, len(items), wanted, f"Fetched {len(items)} {key}")
            if not page or len(items) >= (total if total is not None else max_items):
                break
            if total is None and len(page) < limit:
                break
        truncated = total is not None and len(items) < total
        return {key: items, "total_entries": total, "truncated": truncated}

    async def _run_task_instances(
        self, environment_name: str, dag_id: str, dag_run_id: str
    ) -> Dict[str, Any]:
        return await self._fetch_all(
            environment_name,
            f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
            "task_instances",
        )

    async def _failure_finding(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: str,
        ti: Dict[str, Any],
        context_lines: int,
    ) -> Dict[str, Any]:
        task_id = str(ti.get("task_id"))
        try_number = int(ti.get("try_number") or 1)
        map_index = ti.get("map_index")
        summary = await self.summarize_task_failure(
            environment_name, dag_id, dag_run_id, task_id, try_number, context_lines, map_index
        )
        if try_number > 1 and ("error" in summary or not summary.get("headline")):
            # Some Airflow 2 releases report the next try's number for a finished task.
            earlier = await self.summarize_task_failure(
                environment_name,
                dag_id,
                dag_run_id,
                task_id,
                try_number - 1,
                context_lines,
                map_index,
            )
            if "error" not in earlier and earlier.get("headline"):
                try_number, summary = try_number - 1, earlier
        finding: Dict[str, Any] = {
            "task_id": task_id,
            "map_index": ti.get("map_index"),
            "try_number": try_number,
            "operator": ti.get("operator"),
            "start_date": ti.get("start_date"),
            "end_date": ti.get("end_date"),
            "duration": ti.get("duration"),
            "log_resource_uri": encode_log_resource_uri(
                environment_name, dag_id, dag_run_id, task_id, try_number, map_index
            ),
        }
        if "error" in summary:
            finding["log_error"] = str(summary["error"] or "the log could not be read")
            return finding
        lines: List[str] = []
        for key in ("python_exceptions", "airflow_task_failures", "non_zero_exits"):
            for hit in summary.get(key) or []:
                if hit["line"] not in lines:
                    lines.append(hit["line"])
        finding["headline"] = summary.get("headline")
        finding["error_lines"] = lines[:5]
        return finding

    async def diagnose_dag_run(
        self,
        environment_name: str,
        dag_id: str,
        dag_run_id: str,
        max_tasks: int = 5,
        context_lines: int = 4,
        progress: Optional[Progress] = None,
    ) -> Dict[str, Any]:
        """Run → failed tasks → their logs → the failure lines, plus suggested next steps."""
        run_resp = await self.get_dag_run(environment_name, dag_id, dag_run_id)
        if "error" in run_resp:
            return run_resp
        run = run_resp.get("RestApiResponse") or {}
        fetched = await self._run_task_instances(environment_name, dag_id, dag_run_id)
        if "error" in fetched:
            return fetched
        tis = fetched["task_instances"]

        failed = [ti for ti in tis if ti.get("state") == "failed"]
        to_read = failed[: max(0, max_tasks)]
        findings = []
        for done, ti in enumerate(to_read):
            await _report(progress, done, len(to_read), f"Reading the log of {ti.get('task_id')}")
            findings.append(
                await self._failure_finding(environment_name, dag_id, dag_run_id, ti, context_lines)
            )
        unread = [str(ti.get("task_id")) for ti in failed[len(to_read) :]]
        state = run.get("state")

        steps: List[str] = []
        if state in ("queued", "running"):
            steps.append(f"The run is still {state}: wait_for_dag_run, then diagnose it again.")
        if state == "failed" and not failed:
            steps.append(
                "The run failed without a failed task: check whether it hit its "
                "dagrun_timeout or was marked failed by hand."
            )
        if findings:
            steps.append("Read a full log through its resource link if the excerpt is not enough.")
        silent = [f["task_id"] for f in findings if not f.get("headline") and "log_error" not in f]
        if silent:
            steps.append(f"No error line was recognised in the log of {', '.join(silent)}.")
        unreadable = [f["task_id"] for f in findings if "log_error" in f]
        if unreadable:
            steps.append(
                f"The log of {', '.join(unreadable)} could not be read; get_task_logs can "
                "try another try number."
            )
        if unread:
            steps.append(f"{len(unread)} more failed task(s) were not read; raise max_tasks.")
        if fetched["truncated"]:
            steps.append(
                f"Only {len(tis)} of {fetched['total_entries']} task instances were read; "
                "the counts above are incomplete."
            )
        if failed:
            steps.append("dag_changes shows whether the DAG changed since an earlier run.")
            steps.append(
                "Once the cause is fixed or known to be transient, rerun_failed_tasks (dry run "
                "first) clears the failed tasks so they run again."
            )

        return {
            "dag_id": dag_id,
            "dag_run_id": dag_run_id,
            "state": state,
            "start_date": run.get("start_date"),
            "end_date": run.get("end_date"),
            "task_state_counts": dict(Counter(str(ti.get("state")) for ti in tis)),
            "failed_tasks": findings,
            "unread_failed_task_ids": unread,
            "upstream_failed_task_ids": sorted(
                {str(ti.get("task_id")) for ti in tis if ti.get("state") == "upstream_failed"}
            ),
            "next_steps": steps,
        }

    async def failed_task_ids(
        self, environment_name: str, dag_id: str, dag_run_id: str
    ) -> Dict[str, Any]:
        """Task IDs of a run's task instances in the ``failed`` state."""
        fetched = await self._run_task_instances(environment_name, dag_id, dag_run_id)
        if "error" in fetched:
            return fetched
        if fetched["truncated"]:
            return {
                "error": f"The run has {fetched['total_entries']} task instances, more than "
                f"{len(fetched['task_instances'])} can be read; clear its failed tasks by task_id."
            }
        failed = {
            str(ti.get("task_id"))
            for ti in fetched["task_instances"]
            if ti.get("state") == "failed"
        }
        return {"task_ids": sorted(failed)}

    async def find_slow_runs(
        self,
        environment_name: str,
        dag_id: str,
        recent_runs: int = 5,
        baseline_runs: int = 20,
        threshold: float = 1.5,
        compare_tasks: bool = True,
        progress: Optional[Progress] = None,
    ) -> Dict[str, Any]:
        """Compare recent successful run durations with the median of the runs before them."""
        recent_runs = max(1, min(int(recent_runs), 50))
        baseline_runs = max(1, min(int(baseline_runs), 200))
        fetched = await self._fetch_all(
            environment_name,
            f"/dags/{dag_id}/dagRuns",
            "dag_runs",
            params={"state": ["success"], "order_by": "-start_date"},
            max_items=recent_runs + baseline_runs,
        )
        if "error" in fetched:
            return fetched
        timed = [(r, _duration(r)) for r in fetched["dag_runs"]]
        timed = [(r, d) for r, d in timed if d is not None]
        recent, baseline = timed[:recent_runs], timed[recent_runs:]
        result: Dict[str, Any] = {
            "dag_id": dag_id,
            "threshold": threshold,
            "baseline_run_count": len(baseline),
            "baseline_median_seconds": None,
            "recent": [],
            "regressions": [],
        }
        if not baseline:
            result["note"] = "Not enough earlier successful runs to form a baseline."
            return result
        median = statistics.median(d for _, d in baseline)
        result["baseline_median_seconds"] = round(median, 1)
        for run, duration in recent:
            ratio = round(duration / median, 2) if median else None
            result["recent"].append(
                {
                    "dag_run_id": run.get("dag_run_id"),
                    "start_date": run.get("start_date"),
                    "duration_seconds": round(duration, 1),
                    "ratio_to_baseline": ratio,
                    "regressed": ratio is not None and ratio >= threshold,
                }
            )
        regressed = [r for r in result["recent"] if r["regressed"]]
        result["regressions"] = regressed
        if not (regressed and compare_tasks):
            return result

        task_baseline = baseline[:TASK_BASELINE_RUNS]
        steps = len(task_baseline) + len(regressed)
        by_task: Dict[str, List[float]] = {}
        for done, (run, _) in enumerate(task_baseline):
            await _report(progress, done, steps, "Reading baseline task durations")
            tis = await self._run_task_instances(environment_name, dag_id, run["dag_run_id"])
            if "error" in tis:
                return tis
            for ti in tis["task_instances"]:
                if isinstance(ti.get("duration"), (int, float)):
                    by_task.setdefault(str(ti["task_id"]), []).append(float(ti["duration"]))
        task_medians = {t: statistics.median(ds) for t, ds in by_task.items()}
        for done, entry in enumerate(regressed, start=len(task_baseline)):
            await _report(progress, done, steps, f"Reading {entry['dag_run_id']}")
            tis = await self._run_task_instances(environment_name, dag_id, entry["dag_run_id"])
            if "error" in tis:
                return tis
            slower = []
            for ti in tis["task_instances"]:
                base = task_medians.get(str(ti.get("task_id")))
                if base is not None and isinstance(ti.get("duration"), (int, float)):
                    slower.append(
                        {
                            "task_id": ti["task_id"],
                            "duration_seconds": round(float(ti["duration"]), 1),
                            "baseline_median_seconds": round(base, 1),
                            "added_seconds": round(float(ti["duration"]) - base, 1),
                        }
                    )
            slower.sort(key=lambda s: s["added_seconds"], reverse=True)
            entry["slowest_tasks"] = [s for s in slower if s["added_seconds"] > 0][:5]
        return result

    async def dag_changes(
        self,
        environment_name: str,
        dag_id: str,
        from_version: Optional[int] = None,
        to_version: Optional[int] = None,
        from_run_id: Optional[str] = None,
        to_run_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """What changed in a DAG between two versions (Airflow 3) or two runs (any Airflow)."""
        if bool(from_run_id) != bool(to_run_id):
            return {"error": "Pass both from_run_id and to_run_id, or neither."}
        notes: List[str] = []
        result: Dict[str, Any] = {
            "dag_id": dag_id,
            "versions_supported": False,
            "before": {},
            "after": {},
            "source_diff": None,
            "task_changes": None,
            "notes": notes,
        }
        runs: Dict[str, Dict[str, Any]] = {}
        for side, run_id in (("before", from_run_id), ("after", to_run_id)):
            if run_id:
                resp = await self.get_dag_run(environment_name, dag_id, run_id)
                if "error" in resp:
                    return resp
                runs[side] = resp.get("RestApiResponse") or {}

        listed = self._invoke_airflow_api(
            environment_name,
            "GET",
            f"/dags/{dag_id}/dagVersions",
            params={"order_by": "-version_number", "limit": 2},
        )
        if "error" in listed and listed.get("rest_api_status_code") != 404:
            return listed
        if "error" in listed:
            notes.append(
                "No DAG versions were found: this Airflow has no versions API (added in "
                "Airflow 3.0) or does not know the DAG, so earlier source is not available; "
                "comparing the tasks of two runs instead."
            )
            if from_version is not None or to_version is not None:
                notes.append("from_version and to_version were ignored.")
        else:
            result["versions_supported"] = True
            versions = (listed.get("RestApiResponse") or {}).get("dag_versions") or []
            latest = [v.get("version_number") for v in versions]
            if runs:
                from_version = from_version or _run_version(runs["before"])
                to_version = to_version or _run_version(runs["after"])
            if to_version is None and from_version is None:
                to_version = latest[0] if latest else None
                from_version = latest[1] if len(latest) > 1 else None
            elif from_version is None:
                # Version numbers count up from 1 for each DAG.
                from_version = to_version - 1 if to_version and to_version > 1 else None
            elif to_version is None:
                to_version = latest[0] if latest else None
            if from_version is None or to_version is None:
                notes.append("The DAG has only one version, so there is no earlier source.")
            elif from_version == to_version:
                notes.append(f"Both sides are version {to_version}: the source did not change.")
            else:
                diff = await self._source_diff(environment_name, dag_id, from_version, to_version)
                if "error" in diff:
                    return diff
                result["source_diff"] = diff
            for side, number in (("before", from_version), ("after", to_version)):
                if number is not None:
                    meta = self._invoke_airflow_api(
                        environment_name, "GET", f"/dags/{dag_id}/dagVersions/{number}"
                    )
                    if "error" in meta:
                        notes.append(f"Version {number} could not be read: {meta['error']}")
                    result[side]["version"] = meta.get("RestApiResponse") or {
                        "version_number": number
                    }
                    result[side]["source_resource_uri"] = build_resource_uri(
                        f"dag_source/{quote(environment_name, safe='')}/{quote(dag_id, safe='')}",
                        {"version_number": number},
                    )

        if not runs and not result["versions_supported"]:
            recent = self._invoke_airflow_api(
                environment_name,
                "GET",
                f"/dags/{dag_id}/dagRuns",
                params={"order_by": "-start_date", "limit": 2},
            )
            if "error" in recent:
                return recent
            latest_runs = (recent.get("RestApiResponse") or {}).get("dag_runs") or []
            if len(latest_runs) < 2:
                notes.append("The DAG has fewer than two runs to compare.")
            else:
                runs = {"after": latest_runs[0], "before": latest_runs[1]}
        if runs:
            sides = {}
            for side, run in runs.items():
                result[side]["dag_run_id"] = run.get("dag_run_id")
                tis = await self._run_task_instances(
                    environment_name, dag_id, str(run.get("dag_run_id"))
                )
                if "error" in tis:
                    return tis
                sides[side] = {
                    str(ti.get("task_id")): ti.get("operator") for ti in tis["task_instances"]
                }
            before, after = sides["before"], sides["after"]
            result["task_changes"] = {
                "added": sorted(set(after) - set(before)),
                "removed": sorted(set(before) - set(after)),
                "operator_changed": [
                    {"task_id": t, "from": before[t], "to": after[t]}
                    for t in sorted(set(before) & set(after))
                    if before[t] != after[t]
                ],
            }
        return result

    async def _source_diff(
        self, environment_name: str, dag_id: str, from_version: int, to_version: int
    ) -> Dict[str, Any]:
        sources = []
        for number in (from_version, to_version):
            resp = await self.get_dag_source(environment_name, dag_id, version_number=number)
            if "error" in resp:
                return resp
            sources.append(str((resp.get("RestApiResponse") or {}).get("content") or ""))
        diff = list(
            difflib.unified_diff(
                sources[0].splitlines(),
                sources[1].splitlines(),
                f"version {from_version}",
                f"version {to_version}",
                lineterm="",
            )
        )
        changed = [
            line for line in diff if line[:1] in "+-" and not line.startswith(("+++", "---"))
        ]
        return {
            "from_version": from_version,
            "to_version": to_version,
            "added_lines": sum(1 for line in changed if line.startswith("+")),
            "removed_lines": sum(1 for line in changed if line.startswith("-")),
            "diff": "\n".join(diff[:DIFF_INLINE_LINES]),
            "truncated": len(diff) > DIFF_INLINE_LINES,
        }

    async def list_connections(
        self,
        environment_name: str,
        limit: Optional[int] = 100,
        offset: Optional[int] = 0,
    ) -> Dict[str, Any]:
        """List connections via Airflow API."""
        params: Dict[str, Any] = {"limit": limit, "offset": offset}
        return self._invoke_airflow_api(environment_name, "GET", "/connections", params=params)

    async def list_variables(
        self,
        environment_name: str,
        limit: Optional[int] = 100,
        offset: Optional[int] = 0,
    ) -> Dict[str, Any]:
        """List variables via Airflow API."""
        params: Dict[str, Any] = {"limit": limit, "offset": offset}
        return self._invoke_airflow_api(environment_name, "GET", "/variables", params=params)

    async def get_import_errors(
        self,
        environment_name: str,
        limit: Optional[int] = 100,
        offset: Optional[int] = 0,
    ) -> Dict[str, Any]:
        """Get import errors via Airflow API."""
        params: Dict[str, Any] = {"limit": limit, "offset": offset}
        return self._invoke_airflow_api(environment_name, "GET", "/importErrors", params=params)
