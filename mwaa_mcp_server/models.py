"""Typed tool results, so FastMCP advertises an outputSchema and returns structuredContent.

Field names match the JSON the tools returned before. Every model allows extra fields, so
anything Airflow or MWAA adds still comes through.
"""

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict


class _Result(BaseModel):
    model_config = ConfigDict(extra="allow")


class EnvironmentSummary(_Result):
    Name: str
    Status: Optional[str] = None
    Arn: Optional[str] = None
    CreatedAt: Optional[str] = None
    Error: Optional[str] = None


class EnvironmentList(_Result):
    Environments: List[EnvironmentSummary]
    NextToken: Optional[str] = None


class EnvironmentDetail(_Result):
    Environment: Dict[str, Any]


class EnvironmentArn(_Result):
    Arn: str


class Message(_Result):
    message: str


class CliTokenResult(_Result):
    CliToken: str
    WebServerHostname: str


class WebLoginTokenResult(_Result):
    WebToken: str
    WebServerHostname: str
    IamIdentity: str


class AirflowResponse(_Result):
    """An Airflow REST API response as MWAA's InvokeRestApi returns it."""

    RestApiStatusCode: Optional[int] = None
    RestApiResponse: Any = None


class Pagination(_Result):
    page: int
    page_size: int
    total_count: int
    has_more: bool
    next_resource_uri: Optional[str] = None


class DagRunPage(_Result):
    summary: Dict[str, Any]
    dag_runs: List[Dict[str, Any]]
    pagination: Pagination


class TaskInstancePage(_Result):
    summary: Dict[str, Any]
    task_instances: List[Dict[str, Any]]
    pagination: Pagination


class RecentFailures(_Result):
    """Failed DAG runs when a dag_id is given, failed task instances otherwise."""

    summary: Dict[str, Any]
    dag_runs: Optional[List[Dict[str, Any]]] = None
    task_instances: Optional[List[Dict[str, Any]]] = None
    pagination: Pagination


class TaskLog(_Result):
    summary: Dict[str, Any]
    log_text: str
    resource_uri: str


class DagGraph(_Result):
    summary: Dict[str, Any]
    nodes: List[Dict[str, Any]]
    edges: List[Dict[str, str]]
    mermaid: str


class RunHeatmap(_Result):
    summary: Dict[str, Any]
    task_ids: List[str]
    execution_dates: List[str]
    cells: List[Dict[str, Any]]
    text_grid: str


class LogHit(_Result):
    line_no: int
    line: str
    context_before: List[str]
    context_after: List[str]


class FailureSummary(_Result):
    summary: Dict[str, Any]
    headline: Optional[str] = None
    total_lines: int
    python_exceptions: List[LogHit]
    python_tracebacks: List[LogHit]
    airflow_task_failures: List[LogHit]
    non_zero_exits: List[LogHit]
    resource_uri: str


class _Wait(_Result):
    finished: bool
    timed_out: bool
    elapsed_seconds: float
    polls: int
    timeout_seconds: int


class DagRunWait(_Wait):
    dag_id: str
    dag_run_id: str
    state: Optional[str] = None
    dag_run: Dict[str, Any]


class EnvironmentWait(_Wait):
    name: str
    status: Optional[str] = None
    environment: Dict[str, Any]


class FailedTask(_Result):
    task_id: str
    map_index: Optional[int] = None
    try_number: int
    operator: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    duration: Optional[float] = None
    headline: Optional[str] = None
    error_lines: List[str] = []
    log_error: Optional[str] = None
    log_resource_uri: str


class Diagnosis(_Result):
    dag_id: str
    dag_run_id: str
    state: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    task_state_counts: Dict[str, int]
    failed_tasks: List[FailedTask]
    unread_failed_task_ids: List[str]
    upstream_failed_task_ids: List[str]
    next_steps: List[str]


class Rerun(_Result):
    dag_id: str
    dag_run_id: str
    dry_run: bool
    failed_task_ids: List[str]
    task_instances: List[Dict[str, Any]]


class RecentRun(_Result):
    dag_run_id: Optional[str] = None
    start_date: Optional[str] = None
    duration_seconds: float
    ratio_to_baseline: Optional[float] = None
    regressed: bool
    slowest_tasks: Optional[List[Dict[str, Any]]] = None


class SlowRuns(_Result):
    dag_id: str
    threshold: float
    baseline_run_count: int
    baseline_median_seconds: Optional[float] = None
    recent: List[RecentRun]
    regressions: List[RecentRun]
    note: Optional[str] = None


class SourceDiff(_Result):
    from_version: int
    to_version: int
    added_lines: int
    removed_lines: int
    diff: str
    truncated: bool


class DagChanges(_Result):
    dag_id: str
    versions_supported: bool
    before: Dict[str, Any]
    after: Dict[str, Any]
    source_diff: Optional[SourceDiff] = None
    task_changes: Optional[Dict[str, Any]] = None
    notes: List[str]
