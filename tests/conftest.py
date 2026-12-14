"""Register write tools for in-process tests; read-only registration is tested in a subprocess."""

import os

os.environ.setdefault("MWAA_MCP_READONLY", "false")
