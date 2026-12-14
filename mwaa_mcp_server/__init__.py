"""MCP server for Amazon Managed Workflows for Apache Airflow (MWAA)."""

from .server import mcp
from .tools import MWAATools

__all__ = ["mcp", "MWAATools"]
__version__ = "0.4.0"
