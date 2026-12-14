"""Tests for transport selection and the authenticated HTTP transport."""

from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

from awslabs.mwaa_mcp_server import main as entry
from awslabs.mwaa_mcp_server import server
from awslabs.mwaa_mcp_server.http_auth import load_tokens

TOKEN = "test-token"
MCP_HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}


@pytest.fixture
def http_env(monkeypatch):
    monkeypatch.setenv("MWAA_MCP_AUTH_TOKENS", f" other-token , agent : {TOKEN} ")
    monkeypatch.delenv("MWAA_MCP_READONLY", raising=False)
    monkeypatch.setattr(server.tools, "readonly", False)


@pytest.fixture
def client(http_env):
    with TestClient(entry.create_http_app()) as c:
        yield c


def _list_tools(client, headers):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    return client.post("/mcp", json=body, headers={**MCP_HEADERS, **headers})


def test_stdio_is_the_default(monkeypatch):
    monkeypatch.delenv("MWAA_MCP_TRANSPORT", raising=False)
    with patch.object(entry.mcp, "run") as run, patch("uvicorn.run") as uv:
        entry.main([])
    run.assert_called_once_with()
    uv.assert_not_called()


@pytest.mark.parametrize(
    "argv,env", [(["--transport", "streamable-http"], None), ([], "streamable-http")]
)
def test_http_selected_by_flag_or_env(http_env, monkeypatch, argv, env):
    if env:
        monkeypatch.setenv("MWAA_MCP_TRANSPORT", env)
    monkeypatch.setenv("MWAA_MCP_PORT", "10000")
    with patch.object(entry.mcp, "run") as run, patch("uvicorn.run") as uv:
        entry.main(argv)
    run.assert_not_called()
    assert uv.call_args.kwargs["port"] == 10000
    assert uv.call_args.kwargs["host"] == "127.0.0.1"


def test_http_refuses_to_start_without_tokens(monkeypatch):
    monkeypatch.setenv("MWAA_MCP_AUTH_TOKENS", " , ")
    with pytest.raises(SystemExit, match="MWAA_MCP_AUTH_TOKENS"):
        entry.create_http_app()


def test_http_refuses_to_start_writable(http_env, monkeypatch):
    monkeypatch.setenv("MWAA_MCP_READONLY", "false")
    with pytest.raises(SystemExit, match="read-only"):
        entry.create_http_app()


def test_http_forces_read_only(client):
    assert server.tools.readonly is True


def test_health_needs_no_token(client):
    assert client.get("/health").text == "ok"


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer wrong"},
        {"Authorization": TOKEN},
        {"Authorization": f"Basic {TOKEN}"},
    ],
)
def test_mcp_rejects_missing_or_wrong_token(client, headers):
    response = _list_tools(client, headers)
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


def test_mcp_lists_only_read_tools_with_a_valid_token(client):
    response = _list_tools(client, {"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200
    assert '"name":"list_dag_runs"' in response.text.replace(" ", "")
    for name in entry.HTTP_DISABLED_TOOLS:
        assert f'"name":"{name}"' not in response.text.replace(" ", "")


def test_load_tokens_names_each_token():
    assert load_tokens(" legacy , agent:abc , job.sweep : def , old ,") == [
        ("unnamed", "legacy"),
        ("agent", "abc"),
        ("job.sweep", "def"),
        ("unnamed", "old"),
    ]


@pytest.mark.parametrize(
    "raw,error",
    [
        ("bad name:abc", "name:token"),
        ("agent:", "name:token"),
        (":abc", "name:token"),
        ("agent:abc,agent:def", "names must be unique"),
        ("-:abc", "name:token"),
        ("one:abc,two:abc", "tokens must be unique"),
    ],
)
def test_load_tokens_refuses_bad_entries(raw, error):
    with pytest.raises(SystemExit, match=error):
        load_tokens(raw)


def test_access_log_names_the_caller_and_never_the_token(client, caplog):
    caplog.set_level("INFO", logger="awslabs.mwaa_mcp_server.access")
    _list_tools(client, {"Authorization": f"Bearer {TOKEN}"})
    _list_tools(client, {"Authorization": "Bearer other-token"})
    _list_tools(client, {"Authorization": "Bearer wrong"})
    lines = [r.getMessage() for r in caplog.records if r.name.endswith(".access")]
    assert lines == [
        "caller=agent method=POST path=/mcp status=200",
        "caller=unnamed method=POST path=/mcp status=200",
        "caller=- method=POST path=/mcp status=401",
    ]
    assert not any(secret in caplog.text for secret in (TOKEN, "other-token", "wrong"))


def test_access_log_escapes_the_path(client, caplog):
    caplog.set_level("INFO", logger="awslabs.mwaa_mcp_server.access")
    client.get("/x%0acaller=agent%20status=200")
    lines = [r.getMessage() for r in caplog.records if r.name.endswith(".access")]
    assert lines == ["caller=- method=GET path=/x\\ncaller=agent status=200 status=401"]


def test_websocket_is_closed_without_auth(client):
    from starlette.websockets import WebSocketDisconnect

    with pytest.raises(WebSocketDisconnect) as closed:
        with client.websocket_connect("/mcp", headers={"Authorization": f"Bearer {TOKEN}"}):
            pass
    assert closed.value.code == 1008
