# Development Guide - MWAA MCP Server

## Prerequisites

- Python 3.10+
- [uv](https://docs.astral.sh/uv/) for package management
- AWS credentials configured with MWAA permissions

## Setup

```bash
git clone https://github.com/paschmaria/mwaa-mcp-server.git
cd mwaa-mcp-server
uv sync --frozen --group dev
```

## Running Tests

```bash
# Run all tests with coverage
uv run --frozen pytest --cov=mwaa_mcp_server --cov-branch --cov-report=term-missing

# Run specific test file
uv run --frozen pytest tests/test_server.py -v
```

## Code Quality

```bash
# Type checking
uv run --frozen pyright

# Linting
uv run --frozen ruff check .

# Formatting
uv run --frozen ruff format .
```

## Running the Server Locally

```bash
# Using stdio transport (default)
uv run --frozen mwaa-mcp-server

# With environment variables
AWS_REGION=us-east-1 AWS_PROFILE=default uv run --frozen mwaa-mcp-server
```

## Releasing

1. Bump `version` in `pyproject.toml`, `__version__` in `mwaa_mcp_server/__init__.py`, and both
   `version` fields plus the OCI image tag in `server.json`.
2. Move the `Unreleased` entries in `CHANGELOG.md` under the new version.
3. Merge to `main`, then tag and push: `git tag v0.3.0 && git push origin v0.3.0`.

The `Release` workflow checks that the tag matches all of those versions, then publishes the
package to PyPI, the image to `ghcr.io/paschmaria/mwaa-mcp-server`, and `server.json` to the
MCP Registry.
