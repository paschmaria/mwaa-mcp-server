"""MCP server for Amazon Managed Workflows for Apache Airflow (MWAA)."""

import hashlib
import importlib.metadata
import importlib.util
import json
import logging
import os
from typing import Any, Callable, Dict, List, Optional, Set, Type, TypeVar, Union

from fastmcp import Context, FastMCP
from fastmcp.apps import AppConfig, ResourceCSP
from fastmcp.exceptions import ToolError
from fastmcp.resources import ResourceContent, ResourceResult
from fastmcp.server.elicitation import AcceptedElicitation
from fastmcp.tools import ToolResult
from fastmcp.utilities.json_schema import compress_schema
from fastmcp.utilities.tasks import TaskConfig
from mcp.types import (
    ContentBlock,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitResult,
    InputRequiredResult,
    ResourceLink,
    TextContent,
    ToolAnnotations,
)
from mcp_types.version import MODERN_PROTOCOL_VERSIONS
from pydantic import BaseModel

from .models import (
    AirflowResponse,
    CliTokenResult,
    DagChanges,
    DagGraph,
    DagRunPage,
    DagRunWait,
    Diagnosis,
    EnvironmentArn,
    EnvironmentDetail,
    EnvironmentList,
    EnvironmentWait,
    FailureSummary,
    Message,
    RecentFailures,
    Rerun,
    RunHeatmap,
    SlowRuns,
    TaskInstancePage,
    TaskLog,
    WebLoginTokenResult,
)
from .pagination import DEFAULT_PAGE_SIZE
from .prompts import AIRFLOW_BEST_PRACTICES, DAG_DESIGN_GUIDANCE
from .tools import MWAATools
from .ui_templates import (
    DAG_GRAPH_HTML,
    DAG_GRAPH_URI,
    RUN_HEATMAP_HTML,
    RUN_HEATMAP_URI,
)

# CSP shared by all MCP App resources. esm.sh is used for the MCP Apps
# SDK (it resolves the package main + bundles transitive deps, which
# the legacy ``/app-with-deps`` subpath used to do on unpkg before
# being removed in 1.x). unpkg is kept for Mermaid.
_UI_CSP = ResourceCSP(
    connect_domains=["https://unpkg.com", "https://esm.sh"],
    resource_domains=["https://unpkg.com", "https://esm.sh"],
)

F = TypeVar("F", bound=Callable[..., Any])
M = TypeVar("M", bound=BaseModel)

# Set up logging
logger = logging.getLogger(__name__)
logging.basicConfig(level=getattr(logging, os.getenv("FASTMCP_LOG_LEVEL", "ERROR")))

# Lists only change when the server restarts; resource reads say their own freshness.
LIST_CACHE_TTL_SECONDS = 300

mcp = FastMCP(
    name="mwaa-mcp-server",
    version=importlib.metadata.version("mwaa-mcp-server"),
    instructions=(
        "Model Context Protocol server for Amazon Managed Workflows for Apache Airflow (MWAA)"
    ),
    cache_ttl=LIST_CACHE_TTL_SECONDS,
    cache_scope="private",
)

# Initialize tools
tools = MWAATools()

# Write tools are not registered at all unless MWAA_MCP_READONLY=false.
READ_ONLY = tools.readonly
WRITE_TOOLS: Set[str] = set()

# Long waits can run as background tasks (the io.modelcontextprotocol/tasks extension), which
# needs the fastmcp[tasks] extra. Without it they run in the request and report progress.
_TASK: Union[bool, TaskConfig] = False
if importlib.util.find_spec("fastmcp_tasks"):
    from fastmcp_tasks import TasksExtension

    mcp.add_extension(TasksExtension())
    _TASK = TaskConfig(mode="optional")


def _tool(
    name: str,
    title: str,
    *,
    read_only: bool = True,
    destructive: bool = False,
    idempotent: bool = True,
    open_world: bool = True,
    **kwargs: Any,
) -> Callable[[F], F]:
    """Register a tool with accurate annotations; skip write tools in read-only mode."""
    annotations = ToolAnnotations(
        title=title,
        read_only_hint=read_only,
        destructive_hint=destructive,
        idempotent_hint=idempotent,
        open_world_hint=open_world,
    )

    def decorator(fn: F) -> F:
        if not read_only:
            WRITE_TOOLS.add(name)
            if READ_ONLY:
                return fn
        mcp.tool(name=name, title=title, annotations=annotations, **kwargs)(fn)
        return fn

    return decorator


def _ok(model: Type[M], result: Dict[str, Any]) -> M:
    """Return the typed result, or fail the call with the error payload as its text."""
    if "error" in result:
        raise ToolError(json.dumps(result, default=str))
    return model.model_validate(result)


def _schema(model: Type[BaseModel]) -> Dict[str, Any]:
    return compress_schema(model.model_json_schema(mode="serialization"), prune_titles=True)


def _read(text: str, mime_type: str, ttl_seconds: int = 0) -> ResourceResult:
    """A resource read with its own cache hint: live Airflow data is stale at once (0)."""
    return ResourceResult(
        [ResourceContent(text, mime_type=mime_type)],
        ttl_ms=ttl_seconds * 1000,
        cache_scope="private",
    )


# A DAG source at a given version never changes.
VERSIONED_SOURCE_TTL_SECONDS = 3600


def _links(data: Any) -> List[str]:
    """Every follow-up resource URI in a result, in order, without repeats."""
    found: List[str] = []
    if isinstance(data, dict):
        for key, value in data.items():
            if key.endswith("resource_uri") and isinstance(value, str):
                found.append(value)
            else:
                found.extend(_links(value))
    elif isinstance(data, list):
        for item in data:
            found.extend(_links(item))
    return list(dict.fromkeys(found))


def _linked(result: BaseModel) -> ToolResult:
    """The typed result as text and structured content, plus a resource link per follow-up URI."""
    data = result.model_dump(mode="json")
    content: List[ContentBlock] = [TextContent(type="text", text=json.dumps(data))]
    for uri in _links(data):
        name = uri.split("?")[0].removeprefix("mwaa://")
        content.append(ResourceLink(type="resource_link", uri=uri, name=name))
    return ToolResult(content=content, structured_content=data)


def _can_elicit(ctx: Context) -> bool:
    """Whether the client takes form-mode elicitation (an empty capability means form)."""
    try:
        caps = ctx.session.client_capabilities
    except RuntimeError:
        return False
    elicitation = caps.elicitation if caps is not None else None
    if elicitation is None:
        return False
    return elicitation.form is not None or elicitation.url is None


def _is_modern(ctx: Context) -> bool:
    rc = ctx.request_context
    return rc is not None and rc.protocol_version in MODERN_PROTOCOL_VERSIONS


_CONFIRM_KEY = "confirm"
_CONFIRM_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "boolean", "title": "Confirm"}},
    "required": ["value"],
}


def _ask(question: str, state: str) -> InputRequiredResult:
    params = ElicitRequestFormParams(message=question, requested_schema=_CONFIRM_SCHEMA)
    return InputRequiredResult(
        input_requests={_CONFIRM_KEY: ElicitRequest(method="elicitation/create", params=params)},
        request_state=state,
    )


async def _confirm(
    ctx: Context, question: str, confirm: bool, detail: str = ""
) -> Optional[InputRequiredResult]:
    """Ask the user to approve a destructive action.

    Returns None once the user has approved, or an ``InputRequiredResult`` the tool must
    return to ask them (2026-07-28 connections); raises ``ToolError`` if they refuse.

    A client that supports elicitation is always asked, whatever ``confirm`` says. Only a
    client that cannot be asked falls back to an explicit ``confirm=true`` argument.
    On 2026-07-28 connections the question is asked as a multi round-trip request: the
    retry must carry back the sealed ``requestState`` minted for this exact question and
    ``detail`` (the SDK also binds it to the tool and its arguments, with a 10-minute
    expiry) and an accepted, ticked answer. Anything else asks again or refuses. The state
    is not single-use: within its expiry, the same approved call can be retried.
    """
    if not _can_elicit(ctx):
        if confirm:
            return None
        raise ToolError(
            f"{question} This client cannot show a confirmation prompt: ask the user, and "
            "call again with confirm=true only if they agree. Nothing was changed."
        )
    if not _is_modern(ctx):
        answer = await ctx.elicit(question, response_type=bool, response_title="Confirm")
        if isinstance(answer, AcceptedElicitation) and answer.data is True:
            return None
        raise ToolError(f"Not confirmed ({answer.action}); nothing was changed.")

    state = "confirm:" + hashlib.sha256(f"{question}\0{detail}".encode()).hexdigest()
    answer = (ctx.input_responses or {}).get(_CONFIRM_KEY)
    if ctx.request_state != state or not isinstance(answer, ElicitResult):
        return _ask(question, state)
    if answer.action == "accept" and (answer.content or {}).get("value") is True:
        return None
    raise ToolError(f"Not confirmed ({answer.action}); nothing was changed.")


async def _clear(
    ctx: Context,
    confirm: bool,
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    task_ids: List[str],
    dry_run: bool,
    **flags: bool,
) -> Union[Dict[str, Any], InputRequiredResult]:
    """Dry-run a clear; to apply it, show the user what it affects and ask first."""
    preview = await tools.clear_task_instances(
        environment_name, dag_id, dag_run_id, task_ids, dry_run=True, **flags
    )
    if dry_run or "error" in preview:
        return preview
    affected = (preview.get("RestApiResponse") or {}).get("task_instances") or []
    if not affected:
        return preview
    labels = []
    for ti in affected:
        label = str(ti.get("task_id"))
        map_index = ti.get("map_index")
        if isinstance(map_index, int) and map_index >= 0:
            label += f"[{map_index}]"
        if ti.get("dag_run_id") not in (None, dag_run_id):
            label += f" (run {ti['dag_run_id']})"
        labels.append(label)
    shown = ", ".join(labels[:15]) + (f" and {len(labels) - 15} more" if len(labels) > 15 else "")
    ask = await _confirm(
        ctx,
        f"Clear {len(labels)} task instance(s) of DAG '{dag_id}' run '{dag_run_id}' on "
        f"MWAA environment '{environment_name}' so they run again: {shown}?",
        confirm,
        detail=json.dumps(labels),
    )
    if ask is not None:
        return ask
    return await tools.clear_task_instances(
        environment_name, dag_id, dag_run_id, task_ids, dry_run=False, **flags
    )


# Environment Management Tools
@_tool("list_environments", "List MWAA environments")
async def list_environments(
    ctx: Context,
    max_results: Optional[int] = None,
) -> EnvironmentList:
    """List all MWAA environments in the current AWS account and region.

    Args:
        max_results: Maximum number of environments to return (1-25)

    Returns:
        Dictionary containing list of environment names and metadata
    """
    max_results_int = int(max_results) if max_results is not None else None
    result = await tools.list_environments(max_results_int, progress=ctx.report_progress)
    return _ok(EnvironmentList, result)


@_tool("wait_for_environment", "Wait for MWAA environment", task=_TASK)
async def wait_for_environment(
    ctx: Context,
    name: str,
    timeout_seconds: int = 1800,
    poll_interval_seconds: int = 30,
) -> EnvironmentWait:
    """Wait for an environment to finish creating, updating or deleting.

    Polls until the status is no longer CREATING, UPDATING, DELETING, ROLLING_BACK,
    CREATING_SNAPSHOT, PENDING or MAINTENANCE (an environment that no longer exists reads
    as DELETED), sending a progress notification after each poll. Runs as a background
    task when the client asks for one and the server has FastMCP's task support installed.

    Args:
        name: The name of the MWAA environment
        timeout_seconds: Give up after this many seconds (capped at 3600); the result then
            has ``timed_out`` true and the last status seen
        poll_interval_seconds: Seconds between polls (at least 5)

    Returns:
        {name, status, finished, timed_out, elapsed_seconds, polls, environment}
    """
    result = await tools.wait_for_environment(
        name, int(timeout_seconds), int(poll_interval_seconds), progress=ctx.report_progress
    )
    return _ok(EnvironmentWait, result)


@_tool("get_environment", "Get MWAA environment")
async def get_environment(
    name: str,
) -> EnvironmentDetail:
    """Get detailed information about a specific MWAA environment.

    Args:
        name: The name of the MWAA environment

    Returns:
        Dictionary containing environment details including configuration,
        status, endpoints, and other metadata
    """
    return _ok(EnvironmentDetail, await tools.get_environment(name))


@_tool("create_environment", "Create MWAA environment", read_only=False, idempotent=False)
async def create_environment(
    name: str,
    dag_s3_path: str,
    execution_role_arn: str,
    network_configuration: Dict[str, Any],
    source_bucket_arn: str,
    airflow_version: Optional[str] = None,
    environment_class: Optional[str] = None,
    max_workers: Optional[int] = None,
    min_workers: Optional[int] = None,
    schedulers: Optional[int] = None,
    webserver_access_mode: Optional[str] = None,
    weekly_maintenance_window_start: Optional[str] = None,
    tags: Optional[Dict[str, str]] = None,
    airflow_configuration_options: Optional[Dict[str, str]] = None,
    logging_configuration: Optional[Dict[str, Any]] = None,
    requirements_s3_path: Optional[str] = None,
    plugins_s3_path: Optional[str] = None,
    startup_script_s3_path: Optional[str] = None,
) -> EnvironmentArn:
    """Create a new MWAA environment.

    Args:
        name: Environment name
        dag_s3_path: S3 path to DAGs folder (e.g., s3://bucket/dags)
        execution_role_arn: IAM role ARN for the environment
        network_configuration: VPC configuration with SubnetIds and SecurityGroupIds
        source_bucket_arn: ARN of the S3 bucket containing DAGs
        airflow_version: Apache Airflow version (e.g., "2.7.2")
        environment_class: Environment size
            (mw1.small, mw1.medium, mw1.large, mw1.xlarge, mw1.2xlarge)
        max_workers: Maximum number of workers (1-25)
        min_workers: Minimum number of workers (1-25)
        schedulers: Number of schedulers (2-5)
        webserver_access_mode: PUBLIC_ONLY or PRIVATE_ONLY
        weekly_maintenance_window_start: Maintenance window start (e.g., "SUN:03:00")
        tags: Resource tags
        airflow_configuration_options: Airflow configuration overrides
        logging_configuration: Logging settings for different components
        requirements_s3_path: S3 path to requirements.txt
        plugins_s3_path: S3 path to plugins.zip
        startup_script_s3_path: S3 path to startup script

    Returns:
        Dictionary containing the ARN of the created environment
    """
    max_workers_int = int(max_workers) if max_workers is not None else None
    min_workers_int = int(min_workers) if min_workers is not None else None
    schedulers_int = int(schedulers) if schedulers is not None else None

    result = await tools.create_environment(
        name=name,
        dag_s3_path=dag_s3_path,
        execution_role_arn=execution_role_arn,
        network_configuration=network_configuration,
        source_bucket_arn=source_bucket_arn,
        airflow_version=airflow_version,
        environment_class=environment_class,
        max_workers=max_workers_int,
        min_workers=min_workers_int,
        schedulers=schedulers_int,
        webserver_access_mode=webserver_access_mode,
        weekly_maintenance_window_start=weekly_maintenance_window_start,
        tags=tags,
        airflow_configuration_options=airflow_configuration_options,
        logging_configuration=logging_configuration,
        requirements_s3_path=requirements_s3_path,
        plugins_s3_path=plugins_s3_path,
        startup_script_s3_path=startup_script_s3_path,
    )
    return _ok(EnvironmentArn, result)


@_tool(
    "update_environment",
    "Update MWAA environment",
    read_only=False,
    destructive=True,
    idempotent=False,
)
async def update_environment(
    ctx: Context,
    name: str,
    dag_s3_path: Optional[str] = None,
    execution_role_arn: Optional[str] = None,
    network_configuration: Optional[Dict[str, Any]] = None,
    source_bucket_arn: Optional[str] = None,
    airflow_version: Optional[str] = None,
    environment_class: Optional[str] = None,
    max_workers: Optional[int] = None,
    min_workers: Optional[int] = None,
    schedulers: Optional[int] = None,
    webserver_access_mode: Optional[str] = None,
    weekly_maintenance_window_start: Optional[str] = None,
    airflow_configuration_options: Optional[Dict[str, str]] = None,
    logging_configuration: Optional[Dict[str, Any]] = None,
    requirements_s3_path: Optional[str] = None,
    plugins_s3_path: Optional[str] = None,
    startup_script_s3_path: Optional[str] = None,
    confirm: bool = False,
) -> Union[EnvironmentArn, InputRequiredResult]:
    """Update an existing MWAA environment configuration.

    Only provide the parameters you want to change. The user is asked to confirm first:
    the environment goes into UPDATING while MWAA applies the change, and running tasks
    can be interrupted.

    Args:
        name: Environment name
        dag_s3_path: S3 path to DAGs folder
        execution_role_arn: IAM role ARN
        network_configuration: VPC configuration
        source_bucket_arn: S3 bucket ARN
        airflow_version: Apache Airflow version
        environment_class: Environment size
        max_workers: Maximum workers
        min_workers: Minimum workers
        schedulers: Number of schedulers
        webserver_access_mode: Access mode
        weekly_maintenance_window_start: Maintenance window
        airflow_configuration_options: Configuration overrides
        logging_configuration: Logging settings
        requirements_s3_path: Path to requirements.txt
        plugins_s3_path: Path to plugins.zip
        startup_script_s3_path: Path to startup script
        confirm: Only for clients that cannot show a confirmation prompt: pass true once
            the user has agreed to this update. Ignored when the client can prompt.

    Returns:
        Dictionary containing the environment ARN
    """
    changes = {
        "dag_s3_path": dag_s3_path,
        "execution_role_arn": execution_role_arn,
        "network_configuration": network_configuration,
        "source_bucket_arn": source_bucket_arn,
        "airflow_version": airflow_version,
        "environment_class": environment_class,
        "max_workers": int(max_workers) if max_workers is not None else None,
        "min_workers": int(min_workers) if min_workers is not None else None,
        "schedulers": int(schedulers) if schedulers is not None else None,
        "webserver_access_mode": webserver_access_mode,
        "weekly_maintenance_window_start": weekly_maintenance_window_start,
        "airflow_configuration_options": airflow_configuration_options,
        "logging_configuration": logging_configuration,
        "requirements_s3_path": requirements_s3_path,
        "plugins_s3_path": plugins_s3_path,
        "startup_script_s3_path": startup_script_s3_path,
    }
    changes = {k: v for k, v in changes.items() if v is not None}
    if not changes:
        raise ToolError("Nothing to update: pass at least one setting to change.")
    shown = []
    for key, value in changes.items():
        text = json.dumps(value, default=str)
        shown.append(f"{key}={text if len(text) <= 120 else text[:117] + '...'}")
    ask = await _confirm(
        ctx,
        f"Update MWAA environment '{name}' in {tools.region}: {'; '.join(shown)}? "
        "It goes into UPDATING while MWAA applies this, and running tasks can be interrupted.",
        confirm,
    )
    if ask is not None:
        return ask
    result = await tools.update_environment(name=name, **changes)
    return _ok(EnvironmentArn, result)


@_tool("delete_environment", "Delete MWAA environment", read_only=False, destructive=True)
async def delete_environment(
    ctx: Context,
    name: str,
    confirm: bool = False,
) -> Union[Message, InputRequiredResult]:
    """Delete an MWAA environment. The user is asked to confirm first.

    Args:
        name: The name of the environment to delete
        confirm: Only for clients that cannot show a confirmation prompt: pass true once
            the user has agreed to the deletion. Ignored when the client can prompt.

    Returns:
        Dictionary with deletion confirmation
    """
    ask = await _confirm(
        ctx,
        f"Delete MWAA environment '{name}' in {tools.region}? This cannot be undone.",
        confirm,
    )
    if ask is not None:
        return ask
    return _ok(Message, await tools.delete_environment(name))


@_tool("create_cli_token", "Create Airflow CLI token", read_only=False, idempotent=False)
async def create_cli_token(
    name: str,
) -> CliTokenResult:
    """Create a CLI token for executing Airflow CLI commands.

    Args:
        name: The name of the MWAA environment

    Returns:
        Dictionary containing the CLI token and webserver hostname
    """
    return _ok(CliTokenResult, await tools.create_cli_token(name))


@_tool(
    "create_web_login_token",
    "Create Airflow web login token",
    read_only=False,
    idempotent=False,
)
async def create_web_login_token(
    name: str,
) -> WebLoginTokenResult:
    """Create a web login token for accessing the Airflow UI.

    Args:
        name: The name of the MWAA environment

    Returns:
        Dictionary containing the web token, webserver hostname, and IAM identity
    """
    return _ok(WebLoginTokenResult, await tools.create_web_login_token(name))


# Airflow API Tools
@_tool("list_dags", "List DAGs")
async def list_dags(
    environment_name: str,
    limit: Optional[int] = 100,
    offset: Optional[int] = 0,
    tags: Optional[List[str]] = None,
    dag_id_pattern: Optional[str] = None,
    only_active: Optional[bool] = True,
) -> AirflowResponse:
    """List all DAGs in an MWAA environment.

    Args:
        environment_name: Name of the MWAA environment
        limit: Number of items to return (max 100)
        offset: Number of items to skip
        tags: Filter by DAG tags
        dag_id_pattern: Filter by DAG ID pattern (supports % wildcards)
        only_active: Only return active DAGs

    Returns:
        Dictionary containing list of DAGs with their details
    """
    limit_int = int(limit) if limit is not None else 100
    offset_int = int(offset) if offset is not None else 0

    result = await tools.list_dags(
        environment_name, limit_int, offset_int, tags, dag_id_pattern, only_active
    )
    return _ok(AirflowResponse, result)


@_tool("get_dag", "Get DAG")
async def get_dag(
    environment_name: str,
    dag_id: str,
) -> AirflowResponse:
    """Get details about a specific DAG.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID

    Returns:
        Dictionary containing DAG details including schedule, tags, and state
    """
    return _ok(AirflowResponse, await tools.get_dag(environment_name, dag_id))


@_tool("get_dag_source", "Get DAG source")
async def get_dag_source(
    environment_name: str,
    dag_id: str,
) -> AirflowResponse:
    """Get the source code of a DAG.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID

    Returns:
        Dictionary containing the DAG source code
    """
    return _ok(AirflowResponse, await tools.get_dag_source(environment_name, dag_id))


@_tool("trigger_dag_run", "Trigger DAG run", read_only=False, idempotent=False)
async def trigger_dag_run(
    environment_name: str,
    dag_id: str,
    dag_run_id: Optional[str] = None,
    conf: Optional[Dict[str, Any]] = None,
    note: Optional[str] = None,
) -> AirflowResponse:
    """Trigger a new DAG run.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID to trigger
        dag_run_id: Custom run ID (optional, will be auto-generated if not provided)
        conf: Configuration JSON for the DAG run
        note: Optional note for the DAG run

    Returns:
        Dictionary containing the created DAG run details
    """
    result = await tools.trigger_dag_run(environment_name, dag_id, dag_run_id, conf, note)
    return _ok(AirflowResponse, result)


@_tool(
    "clear_task_instances",
    "Clear task instances",
    read_only=False,
    destructive=True,
    idempotent=False,
)
async def clear_task_instances(
    ctx: Context,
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
    confirm: bool = False,
) -> Union[AirflowResponse, InputRequiredResult]:
    """Clear task instances in a DAG run so they re-run (the Airflow UI "Clear" action).

    Defaults to ``dry_run=True``, which only lists the task instances that would be
    cleared. Call again with ``dry_run=False`` to apply; the user is then shown what will
    be cleared and asked to confirm. Requires MWAA_MCP_READONLY=false.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run whose task instances are cleared
        task_ids: Task IDs to clear (include task group prefixes, e.g. "group.task.run")
        include_downstream: Also clear tasks downstream of task_ids
        include_upstream: Also clear tasks upstream of task_ids
        include_future: Also clear matching tasks in later DAG runs
        include_past: Also clear matching tasks in earlier DAG runs
        only_failed: Only clear task instances in failed or upstream_failed state
        reset_dag_runs: Set the DAG run back to running
        dry_run: If true (default), return the affected task instances without clearing
        confirm: Only for clients that cannot show a confirmation prompt: pass true once
            the user has agreed to clear these task instances. Ignored when the client can
            prompt.

    Returns:
        Dictionary containing the cleared (or, for a dry run, affected) task instances
    """
    result = await _clear(
        ctx,
        confirm,
        environment_name,
        dag_id,
        dag_run_id,
        task_ids,
        dry_run=dry_run,
        include_downstream=include_downstream,
        include_upstream=include_upstream,
        include_future=include_future,
        include_past=include_past,
        only_failed=only_failed,
        reset_dag_runs=reset_dag_runs,
    )
    if isinstance(result, InputRequiredResult):
        return result
    return _ok(AirflowResponse, result)


@_tool("get_dag_run", "Get DAG run")
async def get_dag_run(
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
) -> AirflowResponse:
    """Get details about a specific DAG run.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run ID

    Returns:
        Dictionary containing DAG run details including state and timing
    """
    return _ok(AirflowResponse, await tools.get_dag_run(environment_name, dag_id, dag_run_id))


@_tool("wait_for_dag_run", "Wait for DAG run", task=_TASK)
async def wait_for_dag_run(
    ctx: Context,
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    timeout_seconds: int = 600,
    poll_interval_seconds: int = 15,
) -> DagRunWait:
    """Wait for a DAG run to succeed or fail.

    Polls the run, sending a progress notification after each poll. Runs as a background
    task when the client asks for one and the server has FastMCP's task support installed.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run ID (for example from trigger_dag_run)
        timeout_seconds: Give up after this many seconds (capped at 3600); the result then
            has ``timed_out`` true and the last state seen
        poll_interval_seconds: Seconds between polls (at least 5)

    Returns:
        {dag_id, dag_run_id, state, finished, timed_out, elapsed_seconds, polls, dag_run}
    """
    result = await tools.wait_for_dag_run(
        environment_name,
        dag_id,
        dag_run_id,
        int(timeout_seconds),
        int(poll_interval_seconds),
        progress=ctx.report_progress,
    )
    return _ok(DagRunWait, result)


@_tool("list_dag_runs", "List DAG runs", output_schema=_schema(DagRunPage))
async def list_dag_runs(
    environment_name: str,
    dag_id: str,
    limit: Optional[int] = 100,
    state: Optional[List[str]] = None,
    execution_date_gte: Optional[str] = None,
    execution_date_lte: Optional[str] = None,
    order_by: Optional[str] = "-start_date",
    page: Optional[int] = 1,
    page_size: Optional[int] = DEFAULT_PAGE_SIZE,
) -> ToolResult:
    """List DAG runs for a specific DAG, newest-first by default.

    Returns a paginated envelope (``summary``, ``dag_runs``, ``pagination``)
    rather than a raw blob. The ``pagination.next_resource_uri`` points at a
    follow-up slice — either read it as an MCP resource or re-call this tool
    with ``page=2``.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        limit: Per-API-call limit Airflow uses to populate the source list
        state: Filter by state (queued, running, success, failed)
        execution_date_gte: Filter by execution date >= (ISO format)
        execution_date_lte: Filter by execution date <= (ISO format)
        order_by: Airflow sort key. Default ``-start_date`` (newest first).
            Use ``start_date`` for oldest-first; other valid keys include
            ``execution_date``, ``end_date``, ``id``.
        page: 1-based page index into the result list
        page_size: Items returned per page in the envelope

    Returns:
        Envelope: {summary, dag_runs, pagination}
    """
    result = await tools.list_dag_runs(
        environment_name,
        dag_id,
        int(limit) if limit is not None else 100,
        state,
        execution_date_gte,
        execution_date_lte,
        order_by=order_by,
        page=int(page) if page else 1,
        page_size=int(page_size) if page_size else DEFAULT_PAGE_SIZE,
    )
    return _linked(_ok(DagRunPage, result))


@_tool("get_task_instance", "Get task instance")
async def get_task_instance(
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    task_id: str,
) -> AirflowResponse:
    """Get details about a specific task instance.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run ID
        task_id: The task ID

    Returns:
        Dictionary containing task instance details
    """
    result = await tools.get_task_instance(environment_name, dag_id, dag_run_id, task_id)
    return _ok(AirflowResponse, result)


@_tool("get_task_logs", "Get task logs", output_schema=_schema(TaskLog))
async def get_task_logs(
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    task_try_number: Optional[int] = None,
    map_index: Optional[int] = None,
) -> ToolResult:
    """Get logs for a specific task instance.

    Returns the head and tail of the log inline (enough to spot a failure
    line) plus a ``resource_uri`` for the full body. Read that resource only
    if the inlined excerpt isn't sufficient — it pulls the raw text into the
    host's resource view rather than the conversation.

    For triage, prefer ``summarize_task_failure`` which extracts just the
    relevant error lines.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run ID
        task_id: The task ID
        task_try_number: Specific try number (optional)
        map_index: Map index of a mapped task instance (optional)

    Returns:
        {summary, log_text (head+tail), resource_uri}
    """
    task_try_number_int = int(task_try_number) if task_try_number is not None else None

    result = await tools.get_task_logs(
        environment_name, dag_id, dag_run_id, task_id, task_try_number_int, map_index=map_index
    )
    return _linked(_ok(TaskLog, result))


@_tool("get_dag_graph", "Get DAG graph", app=AppConfig(resource_uri=DAG_GRAPH_URI))
async def get_dag_graph(
    environment_name: str,
    dag_id: str,
) -> DagGraph:
    """Return the task dependency graph of a DAG.

    Pulls Airflow's ``/dags/{dag_id}/tasks`` endpoint and constructs:
    - nodes: one per task, with operator/trigger_rule/pool/retries
    - edges: from each task to each of its downstream tasks
    - mermaid: a ready-to-render ``flowchart LR`` string

    Hosts that support MCP Apps render an interactive Mermaid graph;
    text-only hosts can read the ``mermaid`` field directly.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID

    Returns:
        {summary, nodes, edges, mermaid}
    """
    return _ok(DagGraph, await tools.get_dag_graph(environment_name, dag_id))


@mcp.resource(
    DAG_GRAPH_URI,
    name="dag_graph_ui",
    # MCP Apps spec — hosts only render resources with this MIME as
    # interactive widgets. Without it the host treats the HTML as a
    # text blob and renders nothing visible.
    mime_type="text/html;profile=mcp-app",
    app=AppConfig(csp=_UI_CSP),
)
async def dag_graph_ui() -> str:
    """HTML viewer for DAG dependency graphs (rendered by get_dag_graph)."""
    return DAG_GRAPH_HTML


@_tool("get_dag_run_heatmap", "DAG run heatmap", app=AppConfig(resource_uri=RUN_HEATMAP_URI))
async def get_dag_run_heatmap(
    environment_name: str,
    dag_id: str,
    days: Optional[int] = 14,
) -> RunHeatmap:
    """Build a task × execution_date heatmap of run states for one DAG.

    Pulls the last ``days`` of task instances and groups by
    ``(task_id, execution_date)``, keeping the most recent try per cell.
    Hosts that support MCP Apps render this as a clickable grid (clicking a
    cell can be wired to follow-up tool calls like ``summarize_task_failure``).

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        days: Lookback in days (default 14)

    Returns:
        {summary, task_ids, execution_dates, cells}
    """
    result = await tools.get_dag_run_heatmap(
        environment_name, dag_id, int(days) if days is not None else 14
    )
    return _ok(RunHeatmap, result)


@mcp.resource(
    RUN_HEATMAP_URI,
    name="run_heatmap_ui",
    mime_type="text/html;profile=mcp-app",
    app=AppConfig(csp=_UI_CSP),
)
async def run_heatmap_ui() -> str:
    """HTML viewer for run-history heatmaps (rendered by get_dag_run_heatmap)."""
    return RUN_HEATMAP_HTML


@_tool("list_recent_failures", "List recent failures", output_schema=_schema(RecentFailures))
async def list_recent_failures(
    environment_name: str,
    dag_id: Optional[str] = None,
    days: Optional[int] = 7,
    limit: Optional[int] = 50,
    include_upstream_failed: Optional[bool] = True,
) -> ToolResult:
    """List the most recent failures, newest-first.

    Two modes:
    - With ``dag_id``: failed DAG runs of that DAG, in the last N days.
    - Without ``dag_id``: failed task instances across all DAGs in the
      environment, in the last N days. Useful for "what broke overnight?"

    Args:
        environment_name: Name of the MWAA environment
        dag_id: Optional. If set, restrict to runs of this DAG.
        days: Lookback window in days (default 7)
        limit: Max items pulled from Airflow before paginating (default 50)
        include_upstream_failed: Include ``upstream_failed`` state, not just
            ``failed`` (default True)

    Returns:
        Same envelope as list_dag_runs / list_task_instances.
    """
    result = await tools.list_recent_failures(
        environment_name=environment_name,
        dag_id=dag_id,
        days=int(days) if days is not None else 7,
        limit=int(limit) if limit is not None else 50,
        include_upstream_failed=bool(include_upstream_failed)
        if include_upstream_failed is not None
        else True,
    )
    return _linked(_ok(RecentFailures, result))


@_tool("summarize_task_failure", "Summarize task failure", output_schema=_schema(FailureSummary))
async def summarize_task_failure(
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    task_try_number: Optional[int] = None,
    context_lines: Optional[int] = 4,
    map_index: Optional[int] = None,
) -> ToolResult:
    """Extract just the failure-relevant lines from a task instance's log.

    Replaces the "get_task_logs → grep for FAIL/Exception" pattern. Pulls the
    full log, runs framework-agnostic heuristics (Python tracebacks/exceptions,
    Airflow task-failed markers, non-zero exit codes), and returns matched
    lines with surrounding context plus a headline synopsis.

    Use this for triage. Use ``get_task_logs`` only if you need the raw text.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run ID
        task_id: The task ID
        task_try_number: Specific try number (default 1)
        context_lines: Lines of context before/after each match (default 4)
        map_index: Map index of a mapped task instance (optional)

    Returns:
        ``{summary, headline, python_exceptions, python_tracebacks,
        airflow_task_failures, non_zero_exits, total_lines, resource_uri}``
    """
    result = await tools.summarize_task_failure(
        environment_name,
        dag_id,
        dag_run_id,
        task_id,
        int(task_try_number) if task_try_number is not None else None,
        int(context_lines) if context_lines is not None else 4,
        map_index,
    )
    return _linked(_ok(FailureSummary, result))


@_tool("list_task_instances", "List task instances", output_schema=_schema(TaskInstancePage))
async def list_task_instances(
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
    page: Optional[int] = 1,
    page_size: Optional[int] = DEFAULT_PAGE_SIZE,
) -> ToolResult:
    """List task instances across DAGs with flexible time-based filtering.

    This is the key tool for finding what tasks were running during a specific time window.
    Supports wildcards: omit dag_id or dag_run_id to query across all DAGs/runs.

    Returns a paginated envelope (``summary``, ``task_instances``,
    ``pagination``) with ``pagination.next_resource_uri`` for the next slice.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: Filter by DAG ID (optional - omit for all DAGs)
        dag_run_id: Filter by DAG run ID (optional - omit for all runs)
        start_date_gte: Tasks that started at or after this time (ISO format)
        start_date_lte: Tasks that started at or before this time (ISO format)
        end_date_gte: Tasks that ended at or after this time (ISO format)
        end_date_lte: Tasks that ended at or before this time (ISO format)
        execution_date_gte: Filter by execution/logical date >= (ISO format)
        execution_date_lte: Filter by execution/logical date <= (ISO format)
        state: Filter by state (queued, running, success, failed, etc.)
        pool: Filter by pool name
        queue: Filter by queue name
        duration_gte: Filter by minimum duration in seconds
        duration_lte: Filter by maximum duration in seconds
        order_by: Airflow sort key. Default ``-start_date`` (newest first).
            Pass ``"start_date"`` for oldest-first or ``None`` to let Airflow
            pick its default (which is oldest-first on this endpoint).
        limit: Number of items to return (default 100)
        offset: Number of items to skip for pagination

    Returns:
        Dictionary containing list of task instances with details

    Example - Find tasks running between 2:30-2:40 AM:
        list_task_instances(
            environment_name="my-env",
            start_date_lte="2024-01-15T02:40:00Z",  # Started before 2:40
            end_date_gte="2024-01-15T02:30:00Z",   # Ended after 2:30 (or still running)
        )
    """
    limit_int = int(limit) if limit is not None else 100
    offset_int = int(offset) if offset is not None else 0
    duration_gte_float = float(duration_gte) if duration_gte is not None else None
    duration_lte_float = float(duration_lte) if duration_lte is not None else None

    result = await tools.list_task_instances(
        environment_name=environment_name,
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        start_date_gte=start_date_gte,
        start_date_lte=start_date_lte,
        end_date_gte=end_date_gte,
        end_date_lte=end_date_lte,
        execution_date_gte=execution_date_gte,
        execution_date_lte=execution_date_lte,
        state=state,
        pool=pool,
        queue=queue,
        duration_gte=duration_gte_float,
        duration_lte=duration_lte_float,
        order_by=order_by,
        limit=limit_int,
        offset=offset_int,
        page=int(page) if page else 1,
        page_size=int(page_size) if page_size else DEFAULT_PAGE_SIZE,
    )
    return _linked(_ok(TaskInstancePage, result))


@_tool("diagnose_dag_run", "Diagnose DAG run", output_schema=_schema(Diagnosis))
async def diagnose_dag_run(
    ctx: Context,
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    max_tasks: int = 5,
    context_lines: int = 4,
) -> ToolResult:
    """Find why a DAG run failed: its failed tasks, the error lines in their logs, next steps.

    Reads the run, lists its task instances, and runs summarize_task_failure on up to
    max_tasks failed tasks. Each failed task carries a resource link to its full log.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run to diagnose
        max_tasks: Most failed tasks whose logs are read (default 5)
        context_lines: Log lines kept around each error line (default 4)

    Returns:
        Run state, task state counts, findings per failed task, and suggested next steps
    """
    result = await tools.diagnose_dag_run(
        environment_name,
        dag_id,
        dag_run_id,
        int(max_tasks),
        int(context_lines),
        progress=ctx.report_progress,
    )
    return _linked(_ok(Diagnosis, result))


@_tool(
    "rerun_failed_tasks",
    "Rerun failed tasks",
    read_only=False,
    destructive=True,
    idempotent=False,
)
async def rerun_failed_tasks(
    ctx: Context,
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    dry_run: bool = True,
    confirm: bool = False,
) -> Union[Rerun, InputRequiredResult]:
    """Clear only the failed tasks of a DAG run, and what they blocked, so they run again.

    Defaults to ``dry_run=True``, which only lists what would be cleared. With
    ``dry_run=False`` the user is shown the task instances and asked to confirm. Tasks
    that succeeded are left alone. Requires MWAA_MCP_READONLY=false.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        dag_run_id: The DAG run whose failed tasks are rerun
        dry_run: If true (default), return the affected task instances without clearing
        confirm: Only for clients that cannot show a confirmation prompt: pass true once
            the user has agreed. Ignored when the client can prompt.

    Returns:
        The failed task IDs and the task instances cleared (or, for a dry run, affected)
    """
    failed = await tools.failed_task_ids(environment_name, dag_id, dag_run_id)
    if "error" in failed:
        raise ToolError(json.dumps(failed, default=str))
    task_ids = failed["task_ids"]
    affected: List[Dict[str, Any]] = []
    if task_ids:
        result = await _clear(
            ctx,
            confirm,
            environment_name,
            dag_id,
            dag_run_id,
            task_ids,
            dry_run=dry_run,
            include_downstream=True,
            include_upstream=False,
            include_future=False,
            include_past=False,
            only_failed=True,
            reset_dag_runs=True,
        )
        if isinstance(result, InputRequiredResult):
            return result
        if "error" in result:
            raise ToolError(json.dumps(result, default=str))
        affected = (result.get("RestApiResponse") or {}).get("task_instances") or []
    return Rerun(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        dry_run=dry_run,
        failed_task_ids=task_ids,
        task_instances=affected,
    )


@_tool("find_slow_runs", "Find slow DAG runs")
async def find_slow_runs(
    ctx: Context,
    environment_name: str,
    dag_id: str,
    recent_runs: int = 5,
    baseline_runs: int = 20,
    threshold: float = 1.5,
    compare_tasks: bool = True,
) -> SlowRuns:
    """Flag recent successful runs that took much longer than the runs before them.

    The baseline is the median duration of the baseline_runs successful runs before the
    recent_runs most recent ones. A run regresses when it took at least threshold times
    that median. For each regression, compare_tasks names the tasks that added the most
    time against their own median.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        recent_runs: Most recent successful runs to check (default 5, at most 50)
        baseline_runs: Earlier successful runs that form the baseline (default 20, at most 200)
        threshold: Duration ratio to the baseline median that counts as a regression
        compare_tasks: Name the slowest tasks of each regressed run (default true)

    Returns:
        The baseline median, each recent run's ratio to it, and the regressions
    """
    result = await tools.find_slow_runs(
        environment_name,
        dag_id,
        int(recent_runs),
        int(baseline_runs),
        float(threshold),
        bool(compare_tasks),
        progress=ctx.report_progress,
    )
    return _ok(SlowRuns, result)


@_tool("dag_changes", "Show DAG changes", output_schema=_schema(DagChanges))
async def dag_changes(
    environment_name: str,
    dag_id: str,
    from_version: Optional[int] = None,
    to_version: Optional[int] = None,
    from_run_id: Optional[str] = None,
    to_run_id: Optional[str] = None,
) -> ToolResult:
    """Show what changed in a DAG between two versions or two runs.

    On Airflow 3, which keeps DAG versions, this diffs the source of two versions: the
    versions two runs used when from_run_id and to_run_id are given, the versions named,
    or else the latest two. On Airflow 2 there are no versions, so it compares the tasks
    of two runs (the latest two when none are named): added, removed and changed
    operators. Each side carries a resource link to its full source where available.

    Args:
        environment_name: Name of the MWAA environment
        dag_id: The DAG ID
        from_version: Earlier DAG version number (Airflow 3)
        to_version: Later DAG version number (Airflow 3)
        from_run_id: Earlier DAG run (pass with to_run_id)
        to_run_id: Later DAG run (pass with from_run_id)

    Returns:
        A source diff (Airflow 3) and/or task changes between runs, with notes on what
        this Airflow could not show
    """
    result = await tools.dag_changes(
        environment_name, dag_id, from_version, to_version, from_run_id, to_run_id
    )
    return _linked(_ok(DagChanges, result))


@_tool("list_connections", "List Airflow connections")
async def list_connections(
    environment_name: str,
    limit: Optional[int] = 100,
    offset: Optional[int] = 0,
) -> AirflowResponse:
    """List all Airflow connections in the environment.

    Args:
        environment_name: Name of the MWAA environment
        limit: Number of items to return
        offset: Number of items to skip

    Returns:
        Dictionary containing list of connections
    """
    limit_int = int(limit) if limit is not None else 100
    offset_int = int(offset) if offset is not None else 0

    result = await tools.list_connections(environment_name, limit_int, offset_int)
    return _ok(AirflowResponse, result)


@_tool("list_variables", "List Airflow variables")
async def list_variables(
    environment_name: str,
    limit: Optional[int] = 100,
    offset: Optional[int] = 0,
) -> AirflowResponse:
    """List all Airflow variables in the environment.

    Args:
        environment_name: Name of the MWAA environment
        limit: Number of items to return
        offset: Number of items to skip

    Returns:
        Dictionary containing list of variables
    """
    limit_int = int(limit) if limit is not None else 100
    offset_int = int(offset) if offset is not None else 0

    return _ok(AirflowResponse, await tools.list_variables(environment_name, limit_int, offset_int))


@_tool("get_import_errors", "Get DAG import errors")
async def get_import_errors(
    environment_name: str,
    limit: Optional[int] = 100,
    offset: Optional[int] = 0,
) -> AirflowResponse:
    """Get DAG import errors in the environment.

    Args:
        environment_name: Name of the MWAA environment
        limit: Number of items to return
        offset: Number of items to skip

    Returns:
        Dictionary containing list of import errors
    """
    limit_int = int(limit) if limit is not None else 100
    offset_int = int(offset) if offset is not None else 0

    result = await tools.get_import_errors(environment_name, limit_int, offset_int)
    return _ok(AirflowResponse, result)


# Resource handlers — follow-up URIs returned by list_* and get_task_logs.
# These are stateless: every parameter needed to re-fetch the slice is
# encoded in the URI itself.


@mcp.resource(
    "mwaa://logs/{environment_name}/{dag_id}/{dag_run_id}/{task_id}{?try_number,map_index}",
    name="task_log_full",
    mime_type="text/plain",
)
async def task_log_full(
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    try_number: Optional[str] = None,
    map_index: Optional[str] = None,
) -> ResourceResult:
    """Full task log body. Returned by get_task_logs as resource_uri."""
    try_num = int(try_number) if try_number else None
    result = await tools.get_task_logs(
        environment_name,
        dag_id,
        dag_run_id,
        task_id,
        try_num,
        full=True,
        map_index=int(map_index) if map_index else None,
    )
    if "error" in result:
        return _read(f"Error fetching log: {result['error']}", "text/plain")
    return _read(str(result.get("log_text", "")), "text/plain")


@mcp.resource(
    "mwaa://dag_source/{environment_name}/{dag_id}{?version_number}",
    name="dag_source",
    mime_type="text/plain",
)
async def dag_source(
    environment_name: str, dag_id: str, version_number: Optional[str] = None
) -> ResourceResult:
    """A DAG's source, at a version on Airflow 3. Returned by dag_changes."""
    result = await tools.get_dag_source(
        environment_name, dag_id, int(version_number) if version_number else None
    )
    if "error" in result:
        return _read(f"Error fetching source: {result['error']}", "text/plain")
    source = str((result.get("RestApiResponse") or {}).get("content") or "")
    return _read(source, "text/plain", VERSIONED_SOURCE_TTL_SECONDS if version_number else 0)


@mcp.resource(
    "mwaa://dag_runs/{environment_name}/{dag_id}"
    "{?page,page_size,limit,order_by,state,execution_date_gte,execution_date_lte}",
    name="dag_runs_page",
    mime_type="application/json",
)
async def dag_runs_page(
    environment_name: str,
    dag_id: str,
    page: Optional[str] = "1",
    page_size: Optional[str] = str(DEFAULT_PAGE_SIZE),
    limit: Optional[str] = "100",
    order_by: Optional[str] = "-start_date",
    state: Optional[str] = None,
    execution_date_gte: Optional[str] = None,
    execution_date_lte: Optional[str] = None,
) -> ResourceResult:
    """Follow-up slice of list_dag_runs. Same envelope as the tool."""
    result = await tools.list_dag_runs(
        environment_name=environment_name,
        dag_id=dag_id,
        limit=int(limit) if limit else 100,
        state=[state] if state else None,
        execution_date_gte=execution_date_gte,
        execution_date_lte=execution_date_lte,
        order_by=order_by,
        page=int(page) if page else 1,
        page_size=int(page_size) if page_size else DEFAULT_PAGE_SIZE,
    )
    return _read(json.dumps(result, default=str), "application/json")


@mcp.resource(
    "mwaa://task_instances/{environment_name}/{dag_id}/{dag_run_id}"
    "{?page,page_size,limit,offset,state,start_date_gte,start_date_lte,"
    "end_date_gte,end_date_lte,execution_date_gte,execution_date_lte,"
    "pool,queue,duration_gte,duration_lte,order_by}",
    name="task_instances_page",
    mime_type="application/json",
)
async def task_instances_page(
    environment_name: str,
    dag_id: str,
    dag_run_id: str,
    page: Optional[str] = "1",
    page_size: Optional[str] = str(DEFAULT_PAGE_SIZE),
    limit: Optional[str] = "100",
    offset: Optional[str] = "0",
    state: Optional[str] = None,
    start_date_gte: Optional[str] = None,
    start_date_lte: Optional[str] = None,
    end_date_gte: Optional[str] = None,
    end_date_lte: Optional[str] = None,
    execution_date_gte: Optional[str] = None,
    execution_date_lte: Optional[str] = None,
    pool: Optional[str] = None,
    queue: Optional[str] = None,
    duration_gte: Optional[str] = None,
    duration_lte: Optional[str] = None,
    order_by: Optional[str] = "-start_date",
) -> ResourceResult:
    """Follow-up slice of list_task_instances. Same envelope as the tool."""
    # The wildcards ('~') don't survive URL path matching cleanly; treat them
    # as None to fall back to the wildcard behavior on the tool side.
    dag_id_arg = None if dag_id == "~" else dag_id
    dag_run_arg = None if dag_run_id == "~" else dag_run_id

    result = await tools.list_task_instances(
        environment_name=environment_name,
        dag_id=dag_id_arg,
        dag_run_id=dag_run_arg,
        start_date_gte=start_date_gte,
        start_date_lte=start_date_lte,
        end_date_gte=end_date_gte,
        end_date_lte=end_date_lte,
        execution_date_gte=execution_date_gte,
        execution_date_lte=execution_date_lte,
        state=[state] if state else None,
        pool=pool,
        queue=queue,
        duration_gte=float(duration_gte) if duration_gte else None,
        duration_lte=float(duration_lte) if duration_lte else None,
        order_by=order_by,
        limit=int(limit) if limit else 100,
        offset=int(offset) if offset else 0,
        page=int(page) if page else 1,
        page_size=int(page_size) if page_size else DEFAULT_PAGE_SIZE,
    )
    return _read(json.dumps(result, default=str), "application/json")


# Expert Guidance Tools
@_tool("airflow_best_practices", "Airflow best practices", open_world=False)
async def airflow_best_practices() -> str:
    """Get MWAA and Apache Airflow best practices guidance.

    Returns comprehensive guidance on:
    - DAG design patterns
    - Performance optimization
    - Resource management
    - Error handling
    - Security best practices
    - MWAA-specific considerations
    """
    return AIRFLOW_BEST_PRACTICES


@_tool("dag_design_guidance", "DAG design guidance", open_world=False)
async def dag_design_guidance() -> str:
    """Get detailed guidance on designing efficient Airflow DAGs.

    Returns expert guidance on:
    - Task dependencies and parallelism
    - Dynamic DAG generation
    - Sensor patterns
    - XCom usage
    - Testing strategies
    - Common pitfalls to avoid
    """
    return DAG_DESIGN_GUIDANCE
