"""What every route does around its own work: it lets only a known caller write, and answers each failure as a
problem."""

import logging

from anyio.to_thread import run_sync
from fastapi import Depends, Request
from fastapi.routing import APIRoute
from starlette.requests import ClientDisconnect
from starlette.responses import Response

from ...domain.errors import Invalid, Unauthorized
from ...services.callers import caller
from .answers import refused
from .requests import Body, asked_for

log = logging.getLogger("dock")


def _sent_body(request: Request) -> Body:
    return request.state.body


SENT_BODY = Depends(_sent_body)


class Guarded(APIRoute):
    def get_route_handler(self):
        route = super().get_route_handler()

        async def answer(request: Request) -> Response:
            dock, writes = request.app.state.dock, request.method not in ("GET", "HEAD")
            request.state.body = body = Body(request)
            who = caller(dock.tokens, request.headers.get("authorization")) if writes else None
            try:
                if request.method == "HEAD" and "GET" in self.methods:  # which FastAPI lets through wherever GET is
                    raise Invalid(f"{request.url.path} takes no HEAD")
                if writes and who is None:
                    raise Unauthorized("writing needs a token of this dock, as Authorization: Bearer TOKEN")
                if writes and request.headers.get("content-encoding", "identity") != "identity":
                    raise Invalid("the dock takes bytes as they are, and compresses them itself")
                if writes:
                    dock.store.held()
                if not dock.store.kind.ahead:  # a bucket that does not answer says so in the request itself
                    await run_sync(dock.store.ready)
                response = await route(request)
            except ClientDisconnect:
                log.warning("%s sent only a part of %s %s", who, request.method, asked_for(request))
                return Response(status_code=400)  # nobody reads it
            except Exception as error:
                return await refused(error, request, body)
            if writes:
                log.info("%s: %s %s", who, request.method, asked_for(request))
            return response
        return answer
