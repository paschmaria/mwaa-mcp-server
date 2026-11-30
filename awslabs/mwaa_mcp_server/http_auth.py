"""Bearer-token auth for the streamable-HTTP transport."""

import hmac
import json
from typing import Any, Awaitable, Callable, Iterable

Scope = dict
Receive = Callable[[], Awaitable[dict]]
Send = Callable[[dict], Awaitable[None]]


def load_tokens(raw: str) -> list[str]:
    """Parse a comma-separated token list, dropping blanks."""
    return [t.strip() for t in raw.split(",") if t.strip()]


class BearerAuthMiddleware:
    """Pure-ASGI middleware: every HTTP request except /health needs a listed Bearer token.

    Pure ASGI rather than BaseHTTPMiddleware, which buffers responses and so breaks
    streaming transports.
    """

    def __init__(self, app: Any, tokens: Iterable[str]) -> None:
        self._app = app
        self._tokens = [t.encode() for t in tokens]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("path") == "/health":
            await self._app(scope, receive, send)
            return

        header = b""
        for key, value in scope.get("headers", []):
            if key.lower() == b"authorization":
                header = value
                break
        if header.startswith(b"Bearer ") and self._valid(header[len(b"Bearer ") :]):
            await self._app(scope, receive, send)
            return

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

    def _valid(self, token: bytes) -> bool:
        # Compare against every token so timing does not reveal which one matched.
        matched = False
        for expected in self._tokens:
            matched |= hmac.compare_digest(token, expected)
        return matched
