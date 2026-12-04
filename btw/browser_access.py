"""Limit browser writes and live payment updates to the dashboard's own origin."""

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send


class BrowserOriginMiddleware:
    """Check browser origins before accepting writes or WebSocket connections."""

    def __init__(self, app: ASGIApp) -> None:
        self.app: ASGIApp = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Allow same-origin browsers and command-line clients without an Origin."""
        socket: bool = scope["type"] == "websocket"
        write: bool = scope["type"] == "http" and scope["method"] not in {
            "GET",
            "HEAD",
            "OPTIONS",
        }
        if socket or write:
            headers: Headers = Headers(scope=scope)
            origins: list[str] = headers.getlist("origin")
            scheme: str = "https" if scope["scheme"] in {"https", "wss"} else "http"
            authority: str = (
                headers.get("host", "")
                .lower()
                .removesuffix(":443" if scheme == "https" else ":80")
            )
            if origins and origins != [f"{scheme}://{authority}"]:
                if socket:
                    await send({"type": "websocket.close", "code": 1008})
                else:
                    await PlainTextResponse("Origin is not allowed.", status_code=403)(
                        scope, receive, send
                    )
                return

        async def send_response(message: Message) -> None:
            """Prevent embedding the dashboard and exposing run IDs to linked sites."""
            if message["type"] == "http.response.start":
                response_headers: MutableHeaders = MutableHeaders(scope=message)
                response_headers["Content-Security-Policy"] = (
                    "frame-ancestors 'none'; base-uri 'none'; object-src 'none'"
                )
                response_headers["X-Frame-Options"] = "DENY"
                response_headers["Referrer-Policy"] = "no-referrer"
            await send(message)

        await self.app(
            scope, receive, send_response if scope["type"] == "http" else send
        )
