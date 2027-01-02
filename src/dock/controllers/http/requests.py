"""What a request says: its names, its query, its headers and its body, each checked before it is used."""

import asyncio
import json
import re

import anyio
from anyio.to_thread import run_sync
from starlette.requests import ClientDisconnect

from ...domain.errors import FileTooLarge, Invalid, RangeNotSatisfiable
from ...domain.names import KEY, NAME, SHA256
from ...services.store import CONTENTS

BLOCK = 1 << 20  # bytes of a request handed at once to the thread that stores them
DROPPED, DROPPING = 1 << 30, 60  # bytes and seconds a caller may still send once its request was refused
RANGE = re.compile(r"bytes=(?:([0-9]+)-([0-9]*)|-([0-9]+))")


class Body:
    """A request's body, read once."""

    def __init__(self, request):
        self.receive, self.over, self.received = request.receive, False, 0
        self.said = int(request.headers.get("content-length", 0))
        self.asked_first = "expect" in request.headers  # such a caller sends its body only once it is read

    async def blocks(self):
        held = bytearray()
        while not self.over:
            held += await self._next()
            if len(held) >= BLOCK or (self.over and held):
                yield bytes(held)
                held.clear()

    async def into(self, gathered, most, refusal=FileTooLarge):
        """Hand the body to gathered.write, one block written while the next
        one comes. The refusal is raised for one of more than most bytes, as
        soon as that is known."""
        self._check(self.said, most, refusal)
        writing = None
        try:
            async for block in self.blocks():
                self._check(self.received, most, refusal)
                if writing is not None:
                    await writing
                writing = asyncio.ensure_future(run_sync(gathered.write, block))
            if writing is not None:
                await writing
        finally:
            if writing is not None and not writing.done():
                with anyio.CancelScope(shield=True):
                    await asyncio.wait([writing])

    @staticmethod
    def _check(size, most, refusal):
        if size > most:
            raise refusal(f"the body has more than the {most} bytes the dock takes")

    async def drop(self) -> bool:
        """Read what is left, so a caller refused while it sends gets the
        answer instead of a cut connection. False when it does not end soon:
        the connection cannot serve another request."""
        try:
            async with asyncio.timeout(DROPPING):
                self.received = 0
                while not self.over and not self.asked_first and self.received <= DROPPED:
                    await self._next()
        except (TimeoutError, ClientDisconnect):
            pass
        return self.over

    async def _next(self) -> bytes:
        message = await self.receive()
        if message["type"] == "http.disconnect":
            self.over = True
            raise ClientDisconnect()
        self.over, data = not message.get("more_body", False), message.get("body", b"")
        self.received += len(data)
        return data


def query(request, which) -> str:
    value = request.query_params.get(which)
    if value is None:
        raise Invalid(f"the query needs {which}")
    return value


def path_name(request, which) -> str:
    value = request.path_params[which]
    if not NAME.fullmatch(value):
        raise Invalid(f"not a name: {which}={value!r}")
    return value


def file_key(request) -> str:
    if (sha256 := request.path_params.get("sha256")) is not None:
        if not SHA256.fullmatch(sha256):
            raise Invalid("a content is named by 64 lowercase hexadecimal digits")
        return CONTENTS + sha256
    key = query(request, "key")
    if not KEY.fullmatch(key):
        raise Invalid(f"not a key: {key!r}")
    return key


def result_key(request) -> str:
    stage, fingerprint = path_name(request, "stage"), path_name(request, "fingerprint")
    key = f"cache/{stage}/{fingerprint}"
    if key.startswith(CONTENTS):
        raise Invalid("the stage `files` is where the contents are")
    return key


def byte_range(asked) -> tuple[int | None, int | None]:
    """(first byte, last byte) of a Range header, (None, how many) for the
    last ones."""
    found = RANGE.fullmatch(asked)
    if found is None or max(len(digits or "") for digits in found.groups()) > 18:
        raise Invalid(f"not one range of bytes: {asked!r}")
    first, last, count = found.groups()
    if first is None:
        return None, int(count)
    if last and int(last) < int(first):
        raise Invalid(f"the range ends before it starts: {asked!r}")
    return int(first), int(last) if last else None


def span(asked, size) -> tuple[int, int]:
    first, last = asked
    if first is None:
        first, last = max(0, size - last) if last else size, None
    if first >= size:
        raise RangeNotSatisfiable(size)
    return first, size if last is None else min(size, last + 1)


def record(data) -> dict:
    def refused(constant):
        raise ValueError(f"{constant} is not JSON")

    try:
        found = json.loads(data, parse_constant=refused)
        json.dumps(found, allow_nan=False)  # a number too large to hold reads as infinite
    except (ValueError, RecursionError) as error:
        raise Invalid(f"the body is not JSON: {error}") from None
    if not isinstance(found, dict):
        raise Invalid("a record is a JSON object")
    return found


def takes_zstd(request) -> bool:
    taken = {}
    for one in request.headers.get("accept-encoding", "").split(","):
        name, *parameters = (part.strip().lower() for part in one.split(";"))
        weight = next((part[2:] for part in parameters if part.startswith("q=")), "1")
        try:
            taken[name] = float(weight) > 0
        except ValueError:
            taken[name] = False
    return taken.get("zstd", taken.get("*", False))


def asked_for(request) -> str:
    return request.url.path + (f"?{request.url.query}" if request.url.query else "")
