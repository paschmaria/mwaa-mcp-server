"""Bearer-token auth for the streamable-HTTP transport."""

import hmac
import json
import logging
import re
from typing import Any, Awaitable, Callable, Iterable, Optional

Scope = dict
Receive = Callable[[], Awaitable[dict]]
Send = Callable[[dict], Awaitable[None]]

UNNAMED = "unnamed"
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")

access_log = logging.getLogger("awslabs.mwaa_mcp_server.access")
access_log.setLevel(logging.INFO)


def load_tokens(raw: str) -> list[tuple[str, str]]:
    """Parse comma-separated ``name:token`` entries into (name, token) pairs.

    A bare token, with no ``name:``, is accepted under the name ``unnamed`` so a token list
    from before names existed keeps working; several bare tokens may share that name.
    """
    pairs = []
    for entry in (e.strip() for e in raw.split(",")):
        if not entry:
            continue
        name, sep, token = entry.partition(":")
        if not sep:
            name, token = UNNAMED, entry
        name, token = name.strip(), token.strip()
        if not _NAME.fullmatch(name) or not token:
            raise SystemExit(
                "MWAA_MCP_AUTH_TOKENS entries must be name:token, with a name of letters, "
                "digits, '.', '_' or '-' that starts with a letter or digit"
            )
        pairs.append((name, token))
    names = [name for name, _ in pairs if name != UNNAMED]
    if len(set(names)) != len(names):
        raise SystemExit("MWAA_MCP_AUTH_TOKENS names must be unique")
    if len({token for _, token in pairs}) != len(pairs):
        raise SystemExit("MWAA_MCP_AUTH_TOKENS tokens must be unique")
    return pairs


def _printable(value: str) -> str:
    """Escape control characters so a request can't write its own log lines."""
    return value.encode("unicode_escape").decode("ascii")


class BearerAuthMiddleware:
    """Pure-ASGI middleware: every HTTP request except /health needs a listed Bearer token.

    The matched token's name goes in ``scope["state"]["caller"]`` and in one access-log line
    per request. Pure ASGI rather than BaseHTTPMiddleware, which buffers responses and so
    breaks streaming transports.
    """

    def __init__(self, app: Any, tokens: Iterable[tuple[str, str]]) -> None:
        self._app = app
        self._tokens = [(name, token.encode()) for name, token in tokens]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan" or (
            scope["type"] == "http" and scope.get("path") == "/health"
        ):
            await self._app(scope, receive, send)
            return
        if scope["type"] != "http":
            await send({"type": "websocket.close", "code": 1008})
            return

        header = b""
        for key, value in scope.get("headers", []):
            if key.lower() == b"authorization":
                header = value
                break
        caller = None
        if header.startswith(b"Bearer "):
            caller = self._match(header[len(b"Bearer ") :])

        status = 500

        async def send_and_note_status(message: dict) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            if caller is not None:
                scope.setdefault("state", {})["caller"] = caller
                await self._app(scope, receive, send_and_note_status)
            else:
                await self._reject(send_and_note_status)
        finally:
            access_log.info(
                "caller=%s method=%s path=%s status=%s",
                caller or "-",
                _printable(scope.get("method", "")),
                _printable(scope.get("path", "")),
                status,
            )

    def _match(self, token: bytes) -> Optional[str]:
        # Compare against every token so timing does not reveal which one matched.
        caller = None
        for name, expected in self._tokens:
            if hmac.compare_digest(token, expected):
                caller = name
        return caller

    @staticmethod
    async def _reject(send: Send) -> None:
        await send(
            {
                "type": "http.response.start",
                "status": 401,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"www-authenticate", b"Bearer"),
                ],
            }
        )
        await send(
            {"type": "http.response.body", "body": json.dumps({"error": "Unauthorized"}).encode()}
        )
