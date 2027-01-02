"""The routes of JSON records."""

import contextlib

from anyio.to_thread import run_sync
from fastapi import APIRouter, Request

from ...domain.errors import RecordTooLarge
from .answers import json_answer
from .guard import SENT_BODY, Guarded
from .requests import Body, file_key, record

LARGE = 1 << 20  # stored bytes from which records are read and written one at a time

router = APIRouter(route_class=Guarded)


@router.get("/v1/record")
async def get_record(request: Request):
    dock = request.app.state.dock
    key = file_key(request)
    stored = await run_sync(dock.store.find_record, key)
    if max(stored.size, stored.stored) < LARGE:
        return await json_answer(request, await run_sync(dock.store.get_record, key))
    async with dock.one_large:
        return await json_answer(request, await run_sync(dock.store.get_record, key))


@router.put("/v1/record")
async def put_record(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    key = file_key(request)
    with dock.store.gather(packed=False) as gathered:
        await body.into(gathered, dock.store.record_max, RecordTooLarge)
        async with dock.one_large if gathered.bytes >= LARGE else contextlib.nullcontext():
            kept = await run_sync(_keep_record, dock.store, key, gathered)
            dock.runs.forget(key)
            return await json_answer(request, kept)


def _keep_record(store, key, gathered):
    gathered.close()
    return store.put_record(key, record(gathered.path("plain").read_bytes()))
