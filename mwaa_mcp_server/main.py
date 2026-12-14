"""Entry point for MWAA MCP Server."""

import argparse
import os
from typing import Any, Optional, Sequence

from starlette.requests import Request
from starlette.responses import PlainTextResponse

from . import server
from .http_auth import BearerAuthMiddleware, load_tokens
from .server import mcp

# Hidden over HTTP: they change MWAA or mint Airflow credentials for the caller.
HTTP_DISABLED_TOOLS = {
    "create_environment",
    "update_environment",
    "delete_environment",
    "trigger_dag_run",
    "clear_task_instances",
    "create_cli_token",
    "create_web_login_token",
}


def create_http_app() -> Any:
    """Build the authenticated, read-only streamable-HTTP app."""
    tokens = load_tokens(os.getenv("MWAA_MCP_AUTH_TOKENS", ""))
    if not tokens:
        raise SystemExit("MWAA_MCP_AUTH_TOKENS must list at least one token for HTTP transport")
    if os.getenv("MWAA_MCP_READONLY", "true").lower() != "true":
        raise SystemExit("HTTP transport is read-only; unset MWAA_MCP_READONLY or set it to true")

    server.tools.readonly = True
    mcp.disable(names=HTTP_DISABLED_TOOLS)

    @mcp.custom_route("/health", methods=["GET"])
    async def health(request: Request) -> PlainTextResponse:
        return PlainTextResponse("ok")

    return BearerAuthMiddleware(mcp.http_app(path="/mcp", stateless_http=True), tokens)


def main(argv: Optional[Sequence[str]] = None) -> None:
    """Run the MCP server over stdio (default) or streamable HTTP."""
    parser = argparse.ArgumentParser(prog="mwaa-mcp-server")
    parser.add_argument(
        "--transport",
        choices=["stdio", "streamable-http"],
        default=os.getenv("MWAA_MCP_TRANSPORT", "stdio"),
    )
    args = parser.parse_args(argv)

    if args.transport == "stdio":
        mcp.run()
        return

    import uvicorn

    uvicorn.run(
        create_http_app(),
        host=os.getenv("MWAA_MCP_HOST", "127.0.0.1"),
        port=int(os.getenv("MWAA_MCP_PORT", "8000")),
    )


if __name__ == "__main__":
    main()
