"""The routes of files and of the contents, files named by their sha256."""

import re

from anyio.to_thread import run_sync
from fastapi import APIRouter, Request
from starlette.responses import Response

from ...domain.errors import Invalid, MissingFile
from ...domain.names import SHA256
from .answers import BYTES, FAST, Pieces, begun, compressed, json_answer
from .guard import SENT_BODY, Guarded
from .requests import Body, byte_range, file_key, query, span, takes_zstd

router = APIRouter(route_class=Guarded)


@router.get("/v1/files")
async def list_files(request: Request):
    dock = request.app.state.dock
    limit = request.query_params.get("limit", "1000")
    if not re.fullmatch(r"[0-9]{1,5}", limit) or not 1 <= int(limit) <= 10_000:
        raise Invalid(f"limit is a number from 1 to 10000, not {limit!r}")
    files, after = await run_sync(dock.store.page, query(request, "prefix"), request.query_params.get("after", ""),
                                  int(limit))
    return await json_answer(request, {"files": files, "after": after})


@router.get("/v1/folders")
async def list_folders(request: Request):
    dock = request.app.state.dock
    prefix = query(request, "prefix")
    if not prefix.endswith("/"):
        raise Invalid(f"prefix ends with a slash, unlike {prefix!r}")
    return await json_answer(request, await run_sync(dock.store.folders, prefix))


@router.head("/v1/file")
@router.head("/v1/contents/{sha256}")
async def head_file(request: Request):
    dock = request.app.state.dock
    try:
        key = file_key(request)
    except Invalid as error:  # no file can have it for its key
        raise MissingFile(str(error)) from None
    size = await run_sync(lambda: dock.store.with_file(key, lambda stored: stored.size))
    return Response(headers={"Content-Length": str(size), "Content-Type": BYTES, "Accept-Ranges": "bytes"})


@router.get("/v1/file")
@router.get("/v1/contents/{sha256}")
async def get_file(request: Request):
    dock = request.app.state.dock
    key, asked = file_key(request), request.headers.get("range")
    if asked is not None:
        asked = byte_range(asked)
    return await run_sync(dock.store.with_file, key, lambda stored: _file(request, stored, asked))


def _file(request, stored, asked):
    headers = {"Content-Type": BYTES, "Accept-Ranges": "bytes"}
    if asked is not None:
        start, end = span(asked, stored.size)
        headers |= {"Content-Range": f"bytes {start}-{end - 1}/{stored.size}", "Content-Length": str(end - start)}
        return Pieces(begun(request.app.state.dock.store.part(stored, start, end)), headers, 206)
    headers["Vary"] = "Accept-Encoding"
    if stored.size and takes_zstd(request):
        headers["Content-Encoding"] = "zstd"
        if stored.packed:
            headers["Content-Length"] = str(stored.framed)
            return Pieces(begun(stored.raw_pieces(0, stored.framed)), headers)
        return Pieces(begun(compressed(stored.pieces(), FAST)), headers)
    headers["Content-Length"] = str(stored.size)
    return Pieces(begun(stored.pieces()), headers)


@router.put("/v1/file")
@router.put("/v1/contents/{sha256}")
async def put_file(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    key = file_key(request)
    sha256 = request.path_params.get("sha256") or request.query_params.get("sha256")
    if sha256 is not None and not SHA256.fullmatch(sha256):
        raise Invalid("sha256 is 64 lowercase hexadecimal digits")
    with dock.store.gather_for(key) as gathered:
        await body.into(gathered, dock.file_max)
        kept = await run_sync(dock.store.keep, key, gathered, sha256)
    dock.runs.forget(key)
    return await json_answer(request, kept)


@router.delete("/v1/file")
async def delete_file(request: Request, body: Body = SENT_BODY):
    dock = request.app.state.dock
    key = file_key(request)
    await run_sync(dock.store.delete, key)
    dock.runs.forget(key)
    return Response(status_code=204)
