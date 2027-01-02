"""Whether the dock is there."""

import asyncio
from importlib.metadata import version

import anyio
from anyio.to_thread import run_sync
from fastapi import APIRouter, Request
from starlette.responses import Response

from ...domain.errors import Unavailable
from .guard import Guarded

ANSWER = 20  # seconds what the dock keeps its files on has to say that it is there
VERSION = version("wic-dock")

router = APIRouter(route_class=Guarded)


class Health:
    """Asks the store whether it is there, in a thread no other request delays. Those who ask at once share one
    question."""

    def __init__(self, store):
        self.store, self._thread, self._asked = store, anyio.CapacityLimiter(1), None

    async def check(self):
        if self._asked is None:
            self._asked = asyncio.ensure_future(run_sync(self.store.ready, limiter=self._thread))
            self._asked.add_done_callback(self._answered)
        try:
            async with asyncio.timeout(ANSWER):
                await asyncio.shield(self._asked)
        except TimeoutError:
            raise Unavailable(f"what the dock keeps its files on did not answer within {ANSWER} s") from None
        self.store.held()

    def _answered(self, asked):
        self._asked = None
        if not asked.cancelled():
            asked.exception()  # those who asked got it


@router.get("/v1/health")
async def health(request: Request):
    await request.app.state.dock.health.check()
    return Response(status_code=204, headers={"Service-Version": VERSION})
