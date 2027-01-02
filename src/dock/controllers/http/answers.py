"""What the dock answers: bytes in pieces, JSON, and problems."""

import json
import logging
import tempfile
from compression import zstd

import anyio
from anyio.to_thread import run_sync
from starlette.responses import Response, StreamingResponse

from ... import telemetry
from ...domain.errors import DockError, DockSettingError, RangeNotSatisfiable, Unauthorized, Unavailable
from ...transfers import PIECE
from .requests import asked_for, takes_zstd
from .tracing import described

SENT = 32 << 10  # bytes of an answer handed at once to the server, which holds a few until they are read
HELD = 256 << 10  # bytes of a JSON answer kept in memory while it is sent; a longer one waits on the disk
BYTES, JSON, PROBLEM = "application/octet-stream", "application/json", "application/problem+json"
FAST = -5  # zstd's level for bytes the dock keeps as they are, since they do not shrink

log = logging.getLogger("dock")


class Pieces(StreamingResponse):
    """An answer whose body is an iterator of pieces of bytes, each made in a
    thread. The iterator is closed when the answer ends, whoever ends it."""

    def __init__(self, pieces, headers, status_code=200):
        super().__init__((), status_code, headers, headers["Content-Type"])
        self.pieces = pieces

    async def stream_response(self, send):
        try:
            await send({"type": "http.response.start", "status": self.status_code, "headers": self.raw_headers})
            while (piece := await run_sync(next, self.pieces, None)) is not None:
                for at in range(0, len(piece), SENT):
                    await send({"type": "http.response.body", "body": bytes(piece[at:at + SENT]), "more_body": True})
            await send({"type": "http.response.body", "body": b"", "more_body": False})
        finally:
            with anyio.CancelScope(shield=True):
                await run_sync(getattr(self.pieces, "close", lambda: None))


def bytes_answer(request, pieces, size, headers=None) -> Pieces:
    """The pieces, size bytes in all, compressed when the caller takes it."""
    headers = {"Content-Type": BYTES, "Vary": "Accept-Encoding", **(headers or {})}
    if size and takes_zstd(request):
        headers["Content-Encoding"] = "zstd"
        pieces = compressed(pieces)
    else:
        headers["Content-Length"] = str(size)
    return Pieces(begun(pieces), headers)


async def json_answer(request, value) -> Response:
    """The value as the answer. A long one is not held in memory for as long as its reader takes."""
    return await run_sync(_json, request, value)


def _json(request, value) -> Response:
    data, headers = json.dumps(value).encode(), {"Vary": "Accept-Encoding"}
    size, encoded = len(data), takes_zstd(request)
    if encoded or size > HELD:
        packed = zstd.compress(data)
        if encoded:
            data, headers["Content-Encoding"] = packed, "zstd"
    if len(data) <= HELD:
        return Response(data, media_type=JSON, headers=headers)
    waiting = tempfile.TemporaryFile(dir=request.app.state.dock.store.folder)
    waiting.write(packed)
    waiting.seek(0)
    headers |= {"Content-Type": JSON, "Content-Length": str(len(data))}
    return Pieces(read(waiting) if encoded else decompressed(read(waiting)), headers)


async def refused(error, request, body) -> Response:
    """The answer for what went wrong with a request that may still be coming."""
    if request.method == "HEAD":
        return Response(status_code=problem(error, request).status_code)
    ended = await body.drop()
    return problem(error, request, {} if ended else {"Connection": "close"})


def problem(error, request, headers=None) -> Response:
    """The answer for what went wrong. What the store or this program says of
    itself goes to the log, never to the caller."""
    from botocore.exceptions import BotoCoreError, ClientError

    event = ("storage failed a request", error) if isinstance(error, Unavailable) else None
    if isinstance(error, DockSettingError) or not isinstance(error, DockError):
        if isinstance(error, (OSError, BotoCoreError, ClientError, DockSettingError)):
            log.error("%s %s: %s: %s", request.method, asked_for(request), type(error).__name__, error)
            event = "storage failed a request", error
            error = Unavailable("the dock's files cannot be reached or written now")
        else:
            log.error("%s %s", request.method, asked_for(request), exc_info=error)
            event = "request failed", error
            error = DockError("the dock failed: its log says why")
    if event is not None:
        telemetry.event(event[0], described(request.scope), logging.ERROR, event[1])
    headers = dict(headers or {})
    if isinstance(error, Unauthorized):
        headers["WWW-Authenticate"] = "Bearer"
    if isinstance(error, RangeNotSatisfiable):
        headers["Content-Range"] = f"bytes */{error.size}"
    body = json.dumps({"status": error.status, "code": error.code, "detail": str(error)}).encode()
    return Response(body, error.status, headers, PROBLEM)


def begun(pieces):
    """The same pieces, the first made now: what stops it is still answered
    as a problem."""
    pieces = iter(pieces)
    first = [piece for piece in (next(pieces, None),) if piece is not None]

    def all_of_them():
        try:
            if first:
                yield first.pop()
                yield from pieces
        finally:
            getattr(pieces, "close", lambda: None)()
    return all_of_them()


def compressed(pieces, level=3):
    # as little memory for each reader as compresses well: 2^19 bytes looked back at
    compressor = zstd.ZstdCompressor(options={zstd.CompressionParameter.compression_level: level,
                                              zstd.CompressionParameter.window_log: 19})
    for piece in pieces:
        if data := compressor.compress(piece):
            yield data
    yield compressor.flush()


def read(file):
    with file:
        while data := file.read(SENT):
            yield data


def decompressed(pieces):
    """The bytes of one zstd frame, in pieces of at most PIECE bytes."""
    reader = zstd.ZstdDecompressor()
    for piece in pieces:
        yield reader.decompress(piece, max_length=PIECE)
        while not reader.eof and not reader.needs_input:
            yield reader.decompress(b"", max_length=PIECE)
