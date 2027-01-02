"""The dock over HTTP, as openapi.yaml describes it."""

import asyncio
from contextlib import asynccontextmanager
from importlib.metadata import version

import anyio
from fastapi import FastAPI, Request
from starlette.exceptions import HTTPException

from ... import telemetry
from ...domain.errors import Busy, Invalid, MissingFile
from ...services.runs import Runs
from . import files, health, records, results, runs
from .answers import problem, refused
from .requests import Body
from .stalled import Stalled
from .tracing import Traced


class Dock:
    """What the routes work on."""

    def __init__(self, store, tokens, file_max):
        """tokens: {sha256 of a token: its caller's name} of who may write."""
        self.store, self.runs, self.tokens, self.file_max = store, Runs(store), tokens, file_max
        self.one_large = anyio.CapacityLimiter(1)
        self.health = health.Health(store)


class AtOnce:
    """Answers Busy past most requests under way. Who asks whether the dock is there gets an answer all the same."""

    def __init__(self, app, most):
        self.app, self.most, self.under_way = app, most, 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        if self.under_way >= self.most and scope["path"] != "/v1/health":
            telemetry.busy()
            busy = Busy(f"{self.most} requests are under way: ask again later")
            await problem(busy, Request(scope), {"Retry-After": "5"})(scope, receive, send)
            return
        self.under_way += 1
        try:
            await self.app(scope, receive, send)
        finally:
            self.under_way -= 1


async def _no_route(request, error):
    if error.status_code == 404:
        refusal = MissingFile(f"the dock has nothing at {request.url.path}")
    else:
        refusal = Invalid(f"{request.url.path} takes no {request.method}")
    return await refused(refusal, request, Body(request))


def create_app(dock: Dock, requests_max, stalled, started=None, stopped=None, enough=None) -> FastAPI:
    """started and stopped: called when the server starts and once it ended. enough: the signal that ends every request
    still under way."""
    watch = Stalled(stalled, 2 * requests_max)

    @asynccontextmanager
    async def lifespan(_app):
        if enough is not None:
            asyncio.get_running_loop().add_signal_handler(enough, watch.cut_all)
        async with watch.watching():
            if started is not None:
                started()
            yield
            await watch.ended()
        if stopped is not None:
            stopped()

    app = FastAPI(title="wic-dock", version=version("wic-dock"), lifespan=lifespan, openapi_url=None, docs_url=None,
                  redoc_url=None, redirect_slashes=False, exception_handlers={HTTPException: _no_route},
                  telemetry={"tracing": False, "logs": False, "metrics": True, "auto_configure": False})
    app.state.dock = dock
    for part in (health, files, records, results, runs):
        app.include_router(part.router)
    app.add_middleware(AtOnce, most=requests_max)
    app.add_middleware(watch.middleware)
    app.add_middleware(Traced)
    return app
