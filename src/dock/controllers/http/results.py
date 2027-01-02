"""The routes of results that can be made again."""

import re

from anyio.to_thread import run_sync
from fastapi import APIRouter, Request

from ...domain.errors import Invalid
from .answers import bytes_answer, json_answer
from .guard import SENT_BODY, Guarded
from .requests import Body, result_key

router = APIRouter(route_class=Guarded)


@router.get("/v1/results/{stage}/{fingerprint}")
async def get_result(request: Request):
    dock = request.app.state.dock
    return await run_sync(dock.store.with_file, result_key(request), lambda result: _result(request, *result),
                          dock.store.result)


def _result(request, stored, start, made_by):
    response = bytes_answer(request, stored.pieces(start), stored.size - start)
    if made_by:
        response.raw_headers.append((b"made-by", made_by.encode()))
    return response


@router.put("/v1/results/{stage}/{fingerprint}")
async def put_result(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    key, made_by = result_key(request), request.query_params.get("made_by")
    if made_by is not None and not (re.fullmatch(r"\S+", made_by) and made_by.isprintable()):
        raise Invalid("made_by is one word")
    with dock.store.gather(packed=False) as gathered:
        await body.into(gathered, dock.file_max)
        return await json_answer(request, await run_sync(dock.store.keep_result, key, gathered, made_by))
