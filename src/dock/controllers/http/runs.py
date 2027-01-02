"""The routes of the logs of runs."""

import re

from anyio.to_thread import run_sync
from fastapi import APIRouter, Request
from starlette.responses import Response

from ...domain.errors import Invalid
from ...domain.names import NAME
from .answers import bytes_answer, json_answer
from .guard import SENT_BODY, Guarded
from .requests import Body, path_name, query

router = APIRouter(route_class=Guarded)


@router.get("/v1/runs")
async def list_runs(request: Request):
    dock = request.app.state.dock
    return await json_answer(request, await run_sync(dock.runs.names))


@router.get("/v1/runs/{run}/files")
async def list_run_files(request: Request):
    dock = request.app.state.dock
    return await json_answer(request, await run_sync(dock.runs.files, path_name(request, "run")))


@router.get("/v1/runs/{run}/files/{name}")
async def read_run_file(request: Request):
    run, name, cursor = path_name(request, "run"), path_name(request, "name"), request.query_params.get("cursor")
    return await run_sync(_run_file, request, run, name, cursor)


def _run_file(request, run, name, cursor):
    pieces, size, following = request.app.state.dock.runs.read(run, name, cursor)
    return bytes_answer(request, pieces, size, {"Next-Cursor": following})


@router.put("/v1/runs/{run}/files/{name}")
async def write_run_file(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    run, name = path_name(request, "run"), path_name(request, "name")
    with dock.store.gather(plain=False) as gathered:
        await body.into(gathered, dock.file_max)
        await run_sync(dock.runs.write, run, name, gathered)
    return Response(status_code=204)


@router.post("/v1/runs/{run}/files/{name}/lines")
async def append_run_lines(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    run, name = path_name(request, "run"), path_name(request, "name")
    writer, sequence = query(request, "writer"), query(request, "sequence")
    if not NAME.fullmatch(writer):
        raise Invalid(f"not a name: writer={writer!r}")
    if not re.fullmatch(r"[0-9]{1,18}", sequence) or int(sequence) < 1:
        raise Invalid(f"sequence is a number from 1, not {sequence!r}")
    with dock.store.gather(packed=False) as gathered:
        await body.into(gathered, dock.file_max)
        await run_sync(dock.runs.append, run, name, writer, int(sequence), gathered)
    return Response(status_code=204)


@router.post("/v1/runs/{run}/end")
async def end_run(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    await run_sync(dock.runs.end, path_name(request, "run"))
    return Response(status_code=204)
