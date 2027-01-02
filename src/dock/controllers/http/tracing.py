"""Traces each request under the template of its route, never its URL."""

from ... import telemetry

METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})
UNTRACED = "/v1/health"


class Traced:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] == UNTRACED:
            await self.app(scope, receive, send)
            return
        status = None

        async def sent(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)
        given = [value for name, value in scope["headers"] if name == b"traceparent"]
        parent = telemetry.called_from(given[0].decode("latin-1") if len(given) == 1 else None)
        with telemetry.request(described(scope)["http.request.method"], parent) as span:
            try:
                await self.app(scope, receive, sent)
            finally:
                told = described(scope)
                if "http.route" in told:
                    span.update_name(f"{told['http.request.method']} {told['http.route']}")
                    span.set_attributes(told)
                if status is not None:
                    span.set_attribute("http.response.status_code", status)
                    if status >= 500:
                        telemetry.fail(span, str(status))


def described(scope) -> dict:
    """What may be told of a request."""
    told = {"http.request.method": scope["method"] if scope["method"] in METHODS else "_OTHER"}
    route = getattr(scope.get("route"), "path", None)
    return told if route is None else told | {"http.route": route}
