# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-14

Built on FastMCP 4 and the MCP Python SDK v2, and speaks the 2026-07-28 protocol revision.

### Breaking
- Python 3.11 or newer is required. FastMCP 4.2 dropped Python 3.10.
- `fastmcp` is now `>=4.2.9,<5`. Background tasks need the `fastmcp[tasks]` extra, as before, but run through the `io.modelcontextprotocol/tasks` extension, which clients use only on 2026-07-28 connections.
- Resource-not-found errors use code `-32602` instead of `-32002` (SEP-2164, applied by the SDK).

### Added
- MCP 2026-07-28 alongside every earlier protocol version: stateless requests with no `initialize`, `server/discover`, `subscriptions/listen`, and `resultType` on every result.
- Confirmations for `delete_environment`, `update_environment`, `clear_task_instances` and `rerun_failed_tasks` use multi round-trip requests on 2026-07-28 connections: the tool returns an `input_required` result asking the question, and runs only when the client retries with an accepted answer and the sealed request state minted for that exact question and those arguments (valid for 10 minutes, not single-use). Older connections keep the server-initiated prompt; clients that cannot prompt still need `confirm: true`.
- Cache hints (`ttlMs`, `cacheScope`): lists may be reused for 5 minutes; reads of live Airflow data are stale at once; a DAG source at a given version may be reused for an hour. All hints are `private`.

### Fixed
- `serverInfo.version` reports this package's version instead of FastMCP's.

## [0.3.0] - 2026-12-14

First release under this project's own name, published to PyPI, GHCR and the MCP Registry.

### Breaking
- The distribution is renamed from `awslabs.mwaa-mcp-server` to `mwaa-mcp-server` and the import package from `awslabs.mwaa_mcp_server` to `mwaa_mcp_server`. Install with `uvx mwaa-mcp-server` or `pip install mwaa-mcp-server`; the `mwaa-mcp-server` console script is unchanged. `python -m awslabs.mwaa_mcp_server` becomes `python -m mwaa_mcp_server`.
- Logger names move with the package: the HTTP access logger `awslabs.mwaa_mcp_server.access` is now `mwaa_mcp_server.access`, and module loggers are `mwaa_mcp_server.*`. Update any log filters or handlers keyed on the old names.
- `server.json` now follows the official MCP Registry format (`io.github.paschmaria/mwaa-mcp-server`) and describes the PyPI package and the `ghcr.io/paschmaria/mwaa-mcp-server` image instead of a hosted proxy endpoint. The `hosted` dependency group (`mcp-proxy-for-aws`) is removed.

### Added
- Streamable-HTTP transport (`--transport streamable-http` or `MWAA_MCP_TRANSPORT`): bearer-authenticated through `MWAA_MCP_AUTH_TOKENS`, always read-only, with an unauthenticated `/health`. Each token is named (`name:token`) and every request logs the caller's name, method, path and status, never the token.
- `get_dag_run_heatmap` returns a `text_grid` fallback for hosts that cannot render the MCP App, and the UI templates surface widget render failures.
- `clear_task_instances` tool: clears task instances of a DAG run (the Airflow UI Clear action) with `include_downstream`, `include_upstream`, `include_future`, `include_past`, `only_failed` and `reset_dag_runs`. Defaults to `dry_run=True` and is blocked when `MWAA_MCP_READONLY` is true.
- 6 new tests covering the two Airflow 3.x endpoint shifts and the `order_by` default (including a guard that `list_recent_failures` task-instance mode passes it through).
- LICENSE (Apache-2.0), project URLs, keywords and classifiers.
- GitHub Actions: CI on pull requests and `main`, and a release workflow on `v*` tags that publishes to PyPI (Trusted Publishing), pushes a multi-arch image to GHCR, and publishes `server.json` to the MCP Registry.

### Changed
- Author and copyright are Paschal Onuorah; this is an independent project, not an AWS package.
- The Docker image installs from `uv.lock`, runs the `mwaa-mcp-server` entry point as a non-root user whose home is `/home/app` (matching the documented `~/.aws` mount), and carries the MCP Registry ownership label.
- `list_task_instances` now accepts an `order_by` parameter (default `-start_date`). The default flips the underlying Airflow endpoint from oldest-first to newest-first, matching the behavior callers expect for diagnostic queries. The `summary` and the `next_resource_uri` for follow-up pages both echo the applied `order_by`.

### Fixed
- `fastmcp` is capped below 4. fastmcp 4 removed `fastmcp.server.apps`, so a fresh install that resolved fastmcp 4 failed at import.
- `get_dag_source` now works against Airflow 3.x. The old path `/dags/{dag_id}/dagSource` was removed and returns `404 "API route not found"`; the tool now calls `GET /dagSources/{dag_id}`, with an optional `version_number`.
- `get_import_errors` now uses the top-level `/importErrors` endpoint (Airflow 3.x) instead of `/dags/importErrors`. The old path was being parsed as `/dags/{dag_id="importErrors"}` and returned `404 "Dag with id importErrors was not found"`.
- `list_recent_failures` (task-instance mode) now passes `order_by=-start_date` to Airflow so the batch endpoint returns the most recent failures first. Without this, Airflow defaulted to oldest-first and `days=3` returned an empty result when the env had a long failure history (the recent rows were buried in later pages). The client-side filter+sort added in 0.2.0 stays in place as belt-and-braces.
- MCP App iframes (`dag_graph_ui`, `run_heatmap_ui`) now load the SDK via `https://esm.sh/@modelcontextprotocol/ext-apps@1.7.1?bundle` so all transitive deps (notably zod) are inlined into a single response. Without `?bundle`, the SDK module loaded but its `zod` import resolved from an esm.sh subdomain not in the iframe's CSP `connect-src`, leaving the schema layer half-initialised and throwing `TypeError: t.custom is not a function` at `types.ts:22` the moment the SDK called `zod.custom(...)`. The heatmap and DAG graph iframes therefore stayed at "Waiting for tool output..." indefinitely even though the resource was being served correctly.

## [0.2.0] - 2026-05-27

### Fixed
- `_invoke_airflow_api` now surfaces the underlying Airflow HTTP status code and response body when MWAA returns `RestApiClientException` / `RestApiServerException`. Previously these came back as `{"error": "An error occurred (RestApiClientException) ... : "}` with no diagnostic information — callers couldn't tell a 404 (endpoint missing/renamed in Airflow 3.x) from a 422 (bad param) from a 5xx. Errors now also include `error_code`, `rest_api_status_code`, and `rest_api_response` fields.
- `list_recent_failures` (task-instance mode) now actually returns recent failures. Airflow's batch task-instances endpoint silently ignores `start_date_gte` and defaults to oldest-first ordering, so the previous implementation returned months-old failures in response to a `days=3` query. Now applies the date filter and newest-first sort client-side, with the cutoff exposed in the summary as `client_filtered_cutoff` / `client_filtered_count` / `client_sorted`.
- `summarize_task_failure` docstring no longer advertises framework-specific output keys that the implementation never produced. The documented `Returns:` shape now matches what `LogSummary.to_dict()` actually emits.
- `get_dag_run_heatmap` now actually returns the requested `days` window. Same bug class as `list_recent_failures` — Airflow's batch task-instances endpoint silently ignores `start_date_gte`, so a `days=7` request was returning months-old cells alongside the recent ones. Filters client-side using `_derive_execution_date` (which falls back to `logical_date` / `run_after` / parsing the `dag_run_id` prefix) so failed-before-start task instances with null `start_date` aren't excluded. The applied cutoff is exposed as `summary.client_filtered_cutoff_date`.
- `extract_log_text` now strips MWAA's CloudWatch task handler envelope lines (`Reading remote log from Cloudwatch ...`, `'nextForwardToken'`, `*** Falling back to local log ...`). These are emitted by Airflow's `CloudWatchRemoteLogIO` even when the underlying stream returns no events (e.g. on a failed run whose log retention has expired) and are not actual log content — without stripping, callers saw two meaningless "log" lines that the failure heuristics then tried to extract a diagnosis from.
- MCP App UI resources (`dag_graph_ui`, `run_heatmap_ui`) now declare `mime_type="text/html;profile=mcp-app"`. Without this, MCP Apps-aware hosts (Claude.ai, Claude Desktop) treat the resource as a text blob and skip widget rendering, so the inline heatmap and DAG graph silently failed to appear.

### Changed
- Bumped the MCP Apps SDK pin in `ui_templates.py` from `@modelcontextprotocol/ext-apps@0.4.0` (legacy `/app-with-deps` subpath) to `@1.7.1` via `esm.sh`. The old subpath was removed in the 1.x line and was 404'ing silently; `esm.sh` resolves the package main and bundles transitive deps. CSP now allows `https://esm.sh` alongside `https://unpkg.com` (kept for Mermaid).

### Added
- 5 new tests covering the heatmap client-side filter (including the null-`start_date` derived-date fallback) and the CloudWatch envelope stripping in `extract_log_text`.

## [0.1.0] - 2026-03-06

### Changed
- Restructured project to conform to awslabs/mcp repository contribution standards
- Replaced loguru with Python standard library logging
- Updated fastmcp dependency to >=3.0.0
- Replaced flake8 with ruff for linting
- Switched from requirements.txt to pyproject.toml dependency groups
- Updated entry point to `awslabs.mwaa_mcp_server.main:main`
- Aligned code style to 100-char line length

### Added
- `.python-version` file (3.10)
- `pyrightconfig.json` for type checking
- `server.json` for hosted MCP server metadata
- `DEVELOPMENT.md` with contributor setup instructions
- Expanded test coverage for Airflow API tools, readonly mode, and token creation

### Removed
- `requirements.txt` and `requirements-dev.txt` (replaced by pyproject.toml)
- `loguru` and `httpx` dependencies
- Dead `TestAirflowClient` tests referencing removed `airflow_client.py`

## [1.0.1] - 2025-08-06

### Fixed
- Fixed authentication issue with Airflow REST API by using CLI token directly as Bearer token
- Fixed response handling to return actual API data instead of just success messages
- Added debug information for 401 authentication errors to help with troubleshooting

### Removed
- Removed unused `AirflowClient` class as the implementation now uses AWS SDK's `invoke_rest_api` method directly

## [1.0.0] - 2025-01-31

### Added
- Initial release of MWAA MCP Server
- MWAA environment management tools:
  - List, get, create, update, and delete environments
  - Create CLI and web login tokens
- Airflow REST API integration:
  - DAG management (list, get, trigger)
  - DAG run monitoring
  - Task instance tracking and logs
  - Connections and variables listing
  - Import error diagnostics
- Expert guidance tools:
  - MWAA/Airflow best practices
  - DAG design patterns and optimization
- Docker support with health checks
- Comprehensive documentation and examples
- Read-only mode for safe operations
- Support for multiple AWS profiles and regions

### Security
- IAM-based authentication
- Optional read-only mode
- Secure token handling for Airflow API access

### Documentation
- Comprehensive README with usage examples
- Detailed API documentation for all tools
- Best practices and troubleshooting guide
