# MWAA MCP Server

[![PyPI](https://img.shields.io/pypi/v/mwaa-mcp-server.svg)](https://pypi.org/project/mwaa-mcp-server/)
[![CI](https://github.com/paschmaria/mwaa-mcp-server/actions/workflows/ci.yml/badge.svg)](https://github.com/paschmaria/mwaa-mcp-server/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

Model Context Protocol (MCP) server for Amazon Managed Workflows for Apache Airflow (MWAA).

It lets AI assistants work with your MWAA environments and the Airflow inside them: list and
trigger DAGs, follow runs, read task logs, summarize failures, draw DAG graphs and run heatmaps,
and manage environments.

This is an independent project. It is not affiliated with or endorsed by Amazon Web Services.

<!-- mcp-name: io.github.paschmaria/mwaa-mcp-server -->

## Why this server

AWS's general-purpose AWS MCP Server exposes AWS service APIs, which for MWAA means the
environment-level calls (`ListEnvironments`, `GetEnvironment`, `CreateCliToken` and so on).
This server works one level up, at the Airflow level: it calls Airflow's REST API through MWAA
and shapes the results for an assistant. It covers DAGs, DAG runs, task instances and their
logs, recent failures across DAGs, a failure summary drawn from the task log, DAG graphs, run
heatmaps, connections, variables and import errors, plus MWAA environment management. Use it
alongside the general server when you work on Airflow pipelines on MWAA.

## Features

### MWAA Environment Management

- **List and describe environments** - View all MWAA environments and their configurations
- **Create and update environments** - Deploy new environments or modify existing ones
- **Delete environments** - Clean up unused environments
- **Generate access tokens** - Create CLI and web UI access tokens

### Airflow Operations

- **DAG Management** - List, view source, and trigger DAGs
- **DAG Runs** - Monitor runs, and clear task instances to re-run them
- **Task Instances** - Track individual task status and logs
- **Failure diagnosis** - List recent failures and summarize a failed task from its log
- **Visualizations** - DAG graphs and run heatmaps, rendered inline by MCP Apps-aware hosts
- **Connections & Variables** - View Airflow connections and variables
- **Import Errors** - Diagnose DAG parsing issues

### Expert Guidance

- **Best Practices** - Get MWAA and Airflow best practices
- **DAG Design** - Expert guidance on workflow design patterns

### For agents

- **Tool annotations** - Every tool carries a title and `readOnlyHint`, `destructiveHint`,
  `idempotentHint` and `openWorldHint`, so clients can tell reads from writes and decide
  what needs approval.
- **Structured output** - Tools declare an `outputSchema` and return `structuredContent`,
  with the same JSON in a text block for clients that read text only. Field names are the
  ones the tools returned before. A failed MWAA or Airflow call comes back as a tool error
  (`isError: true`) whose text is the error payload, including Airflow's status code and body.
- **Confirmation before destructive actions** - `delete_environment`, `update_environment`, `rerun_failed_tasks` and
  `clear_task_instances` (when not a dry run) ask the user to confirm through MCP elicitation,
  naming the environment, DAG run and, for a clear, the task instances it would reset. On a
  2026-07-28 connection the question comes back as an `input_required` result and the client
  retries with the answer; older protocol versions get a server-initiated prompt. A
  declined or cancelled prompt changes nothing. A client without elicitation must pass
  `confirm: true`, which the agent should only do once the user has agreed; a client that
  can prompt is always prompted, whatever `confirm` says.
- **Progress and bounded waits** - `wait_for_dag_run` and `wait_for_environment` poll until a
  run succeeds or fails, or an environment leaves CREATING/UPDATING/DELETING, sending a
  progress notification after each poll. Each takes `timeout_seconds` (capped at 3600) and
  returns `timed_out: true` with the last state seen if it runs out. With FastMCP's task
  support installed (`pip install "fastmcp[tasks]"`), both can also run as background tasks
  (the `io.modelcontextprotocol/tasks` extension) for 2026-07-28 clients that ask. `list_environments` reports progress per environment.
- **Whole-job tools** - `diagnose_dag_run` goes from a run to its failed tasks, the error
  lines in their logs and suggested next steps, with a resource link to each full log.
  `rerun_failed_tasks` clears only a run's failed tasks and what they blocked (a dry run by
  default; applying it asks for confirmation). `find_slow_runs` compares recent successful
  run durations with the median of earlier runs and names the tasks that added the time.
  `dag_changes` diffs the source of two DAG versions on Airflow 3, or compares the tasks of
  two runs on Airflow 2, which keeps no versions.
- **Resource links** - Results that point to a fuller payload (a full log, the next page of
  a list, a DAG version's source) carry a `resource_link` content block for each one.
- **Stateless and traceable** - The server speaks MCP 2026-07-28 (no `initialize`, discovery
  through `server/discover`, `subscriptions/listen` accepted though this server never
  changes its lists or resources) and every earlier protocol version for
  older clients. `tools/list` returns tools in the same order every time. No state is kept
  between calls: follow-up URIs encode everything needed to fetch them, and the HTTP
  transport runs stateless. A W3C `traceparent` / `tracestate` in a request's `_meta`
  parents the server's OpenTelemetry span.
- **Cache hints** - Lists (`tools/list`, `resources/list` and the rest) say clients may reuse
  them for 5 minutes (`ttlMs`, `cacheScope: "private"`). Reads of live Airflow data (logs,
  run and task-instance pages, the current DAG source) say `ttlMs: 0`; a DAG source at a
  given version may be reused for an hour.

### Read-only mode

Read-only mode is on by default. The write tools are then not registered at all, so a client
never sees them: `create_environment`, `update_environment`, `delete_environment`,
`trigger_dag_run`, `clear_task_instances`, `rerun_failed_tasks`, and `create_cli_token` and `create_web_login_token`
(a CLI or web token lets its holder run anything in Airflow). Set `MWAA_MCP_READONLY=false` to
register them.

## Prerequisites

- **AWS credentials** with the permissions listed under [Required AWS Permissions](#required-aws-permissions)
- **Python** 3.11 or higher, or Docker
- **[uv](https://docs.astral.sh/uv/)** (recommended) for `uvx`

## Installation

Run it without installing, with uv:

```bash
uvx mwaa-mcp-server
```

Or install it with pip:

```bash
pip install mwaa-mcp-server
mwaa-mcp-server
```

Or run the container image (`linux/amd64` and `linux/arm64`):

```bash
docker run -i --rm \
  -e AWS_PROFILE=your-profile \
  -e AWS_REGION=us-east-1 \
  -v ~/.aws:/home/app/.aws:ro \
  ghcr.io/paschmaria/mwaa-mcp-server:latest
```

The server speaks MCP over stdio by default, so an MCP client normally starts it for you; see
[MCP Client Configuration](#mcp-client-configuration).

## Configuration

### Environment Variables

- `AWS_PROFILE` - AWS credential profile to use (default: uses AWS credential chain)
- `AWS_REGION` - AWS region for MWAA operations (default: us-east-1)
- `MWAA_MCP_READONLY` - Read-only mode, on by default. Set to `false` to register the write tools (see [Read-only mode](#read-only-mode))
- `FASTMCP_LOG_LEVEL` - Logging level: ERROR, WARNING, INFO, DEBUG (default: ERROR)
- `MWAA_MCP_TRANSPORT` - `stdio` (default) or `streamable-http`; `--transport` overrides it

### Hosted (streamable HTTP)

`--transport streamable-http` serves MCP at `/mcp` (no trailing slash; `/mcp/` redirects)
and an unauthenticated `/health`. Every other request needs `Authorization: Bearer <token>`
for a token in `MWAA_MCP_AUTH_TOKENS`, a comma-separated list of `name:token` entries
(for example `ci:<token>,nightly-report:<token>`); the server refuses to start without one.
Names are letters, digits, `.`, `_` or `-`, start with a letter or digit, and must be unique,
as must tokens. Give
each caller its own entry: every request logs one line with the matched name, method, path
and status (never the token), and removing an entry revokes that caller alone. A bare token
with no `name:` still works and is logged as `unnamed`; a bare token containing `:` is read
as `name:token`, so name it. WebSocket connections are refused. It is always read-only: it refuses to start with `MWAA_MCP_READONLY=false`
and hides every write tool listed under [Read-only mode](#read-only-mode).
`MWAA_MCP_HOST` (default `127.0.0.1`) and `MWAA_MCP_PORT` (default `8000`) set the bind.
The per-request access log uses the `mwaa_mcp_server.access` logger.

### MCP Client Configuration

#### Claude Code

```bash
claude mcp add mwaa \
  --env AWS_PROFILE=your-profile \
  --env AWS_REGION=us-east-1 \
  -- uvx mwaa-mcp-server
```

#### Claude Desktop

`~/Library/Application Support/Claude/claude_desktop_config.json` (macOS)
`%APPDATA%\Claude\claude_desktop_config.json` (Windows)

```json
{
  "mcpServers": {
    "mwaa": {
      "command": "uvx",
      "args": ["mwaa-mcp-server"],
      "env": {
        "AWS_PROFILE": "your-profile",
        "AWS_REGION": "us-east-1",
        "MWAA_MCP_READONLY": "true",
        "FASTMCP_LOG_LEVEL": "ERROR"
      }
    }
  }
}
```

#### Cursor

`~/.cursor/mcp.json` (global) or `.cursor/mcp.json` (project) takes the same shape:

```json
{
  "mcpServers": {
    "mwaa": {
      "command": "uvx",
      "args": ["mwaa-mcp-server"],
      "env": {
        "AWS_PROFILE": "your-profile",
        "AWS_REGION": "us-east-1"
      }
    }
  }
}
```

#### Docker

Any of the clients above can run the image instead of `uvx`:

```json
{
  "mcpServers": {
    "mwaa": {
      "command": "docker",
      "args": [
        "run",
        "--rm",
        "--interactive",
        "--env",
        "AWS_PROFILE=your-profile",
        "--env",
        "AWS_REGION=us-east-1",
        "--env",
        "MWAA_MCP_READONLY=true",
        "-v",
        "/Users/you/.aws:/home/app/.aws:ro",
        "ghcr.io/paschmaria/mwaa-mcp-server:latest"
      ]
    }
  }
}
```

Use an absolute path for the `~/.aws` mount; MCP clients do not expand `~`.

#### Other MCP Clients

Refer to your MCP client's documentation for configuration details.

## Usage Examples

### Environment Management

```
"List all MWAA environments in my account"
"Show me details about the 'production-airflow' environment"
"Create a new MWAA environment called 'dev-airflow' with 2 schedulers"
"Update the production environment to use Airflow 2.7.2"
```

### DAG Operations

```
"List all DAGs in the production environment"
"Show me the source code for the 'etl_pipeline' DAG"
"Trigger the 'daily_report' DAG with config {'date': '2024-01-01'}"
"Check the status of the latest run for 'data_processing' DAG"
```

### Monitoring and Troubleshooting

```
"Show me failed DAG runs from the last 24 hours"
"Get logs for the 'extract_data' task that failed"
"List all import errors in the development environment"
"Show me all Airflow connections configured in production"
```

### Best Practices

```
"What are the best practices for MWAA environment sizing?"
"How should I design a DAG for parallel data processing?"
"Give me guidance on handling errors in Airflow tasks"
```

## Required AWS Permissions

The IAM user or role needs the following permissions:

### MWAA Permissions

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "airflow:CreateCliToken",
        "airflow:CreateWebLoginToken",
        "airflow:GetEnvironment",
        "airflow:InvokeRestApi",
        "airflow:ListEnvironments"
      ],
      "Resource": "*"
    }
  ]
}
```

`airflow:InvokeRestApi` covers every Airflow-level tool (DAGs, runs, tasks, logs, connections,
variables, import errors). Scope `Resource` to specific environments if you prefer.

### Additional Permissions for Write Operations

```json
{
  "Effect": "Allow",
  "Action": [
    "airflow:CreateEnvironment",
    "airflow:UpdateEnvironment",
    "airflow:DeleteEnvironment"
  ],
  "Resource": "*"
}
```

## Development

See [DEVELOPMENT.md](DEVELOPMENT.md).

```bash
git clone https://github.com/paschmaria/mwaa-mcp-server.git
cd mwaa-mcp-server
uv sync --frozen --group dev
uv run --frozen pytest
```

### Building Docker Image

```bash
docker build -t mwaa-mcp-server .

docker run -it --rm \
  -e AWS_PROFILE=default \
  -e AWS_REGION=us-east-1 \
  -e MWAA_MCP_READONLY=false \
  -e FASTMCP_LOG_LEVEL=ERROR \
  -v ~/.aws:/home/app/.aws:ro \
  mwaa-mcp-server
```

## Troubleshooting

### Common Issues

1. **Authentication Errors**
   - Verify AWS credentials are configured correctly
   - Check IAM permissions for MWAA operations
   - Ensure the correct AWS region is specified

2. **Connection Timeouts**
   - Check VPC and security group configurations
   - Verify MWAA environment is in AVAILABLE state
   - Ensure your network can reach MWAA endpoints

3. **Import Errors in DAGs**
   - Use the `get_import_errors` tool to diagnose
   - Check CloudWatch logs for detailed error messages
   - Verify all dependencies are in requirements.txt

## Contributing

Issues and pull requests are welcome at
[github.com/paschmaria/mwaa-mcp-server](https://github.com/paschmaria/mwaa-mcp-server).

## License

Licensed under the Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
