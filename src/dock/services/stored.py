"""One stored file, read as it was when it was found: a file replaced
meanwhile raises Changed, so a reader never gets bytes of two files."""

import functools

from ..domain import blocks
from ..domain.errors import CorruptFile
from ..ports.kind import Changed
from ..transfers import PIECE, downloads

PACKED = "!.zst"  # the end of the name of a file kept compressed, which no key can have
OLD = ".zst"  # what it was before: a key can end so too, so the file itself says which it is (dock.services.store)
TAIL = 64 << 10  # bytes read at a compressed file's end for its seek table: the whole table up to 8,000 frames


class Stored:
    def __init__(self, kind, name, packed=None):
        """The file a kind holds under name now, compressed when packed, or
        when packed is None and name says so. Absent, or CorruptFile when it
        is not in its format."""
        self.kind, self.name = kind, name
        self.packed = name.endswith(OLD) if packed is None else packed
        self.stored, self.version = kind.look(name)
        self._end = b""  # the file's last bytes, once read for its seek table

    @functools.cached_property
    def table(self) -> blocks.SeekTable:
        def end(length):
            read = self.raw(max(0, self.stored - length), length)
            self._end = self._end or read
            return read

        try:
            table = _table(end, self.stored)
            if table.stored[-1] + table.tail(table.count) != self.stored:
                raise blocks.BadTable("not the length its seek table says")
        except blocks.BadTable as error:
            raise CorruptFile(f"{self.name}: {error}") from None
        return table

    @property
    def size(self) -> int:
        """The original bytes' length."""
        return self.table.size if self.packed else self.stored

    @property
    def framed(self) -> int:
        """The length of a compressed file without its seek table: as it is,
        what any zstd reader takes."""
        return self.table.stored[-1]

    def raw(self, start, length) -> bytes:
        """Stored bytes."""
        length = min(length, self.stored - start)
        if length <= 0:
            return b""
        if (held := start - (self.stored - len(self._end))) >= 0:
            return self._end[held:held + length]
        data, version = self.kind.read(self.name, start, length)
        if version != self.version:
            raise Changed(self.name)
        if len(data) != length:
            raise CorruptFile(f"{self.name}: ends before its {self.stored} bytes")
        return data

    def is_of_a_writer(self) -> bool:
        """Whether the file is, to all appearances, one dock.domain.blocks.Writer
        made."""
        try:
            return self.table.is_of_a_writer(self.stored)
        except CorruptFile:
            return False

    def frame(self, number, data) -> bytes:
        """The original bytes of a frame whose stored bytes are data."""
        try:
            return blocks.frame(data, self.table.original[number + 1] - self.table.original[number])
        except blocks.BadFrame as error:
            raise CorruptFile(f"{self.name}: frame {number}: {error}") from None

    def pieces(self, start=0, end=None):
        """The original bytes from start to end (None: the last), in pieces of
        at most PIECE bytes."""
        end = self.size if end is None else end
        if not self.packed:
            return self.raw_pieces(start, end)
        return _in_pieces(self.kind, self._original, self._cut, start, end)

    def raw_pieces(self, start, end):
        """Stored bytes from start to end, in pieces of at most PIECE bytes."""
        return _in_pieces(self.kind, lambda at, stop: self.raw(at, stop - at),
                          lambda at, size: at + size, start, end)

    def _original(self, start, end) -> bytes:
        """The original bytes from start to end, from the frames that hold them."""
        table, frames = self.table, self.table.frames(start, end - start)
        above = table.stored[frames[0]]
        data = memoryview(self.raw(above, table.stored[frames[-1] + 1] - above))
        joined = b"".join(self.frame(i, data[table.stored[i] - above:table.stored[i + 1] - above]) for i in frames)
        at = table.original[frames[0]]
        return joined if (start, end) == (at, at + len(joined)) else joined[start - at:end - at]

    def _cut(self, at, size) -> int:
        """Where a part from at ends that takes about size bytes, original or
        stored, whichever is more, at the end of a frame."""
        table = self.table
        first = last = table.frames(at, 1)[0]
        while (last + 1 < table.count and table.original[last + 2] - table.original[first] <= size
               and table.stored[last + 2] - table.stored[first] <= size):
            last += 1
        return table.original[last + 1]


def _table(end, size) -> blocks.SeekTable:
    """The table of a file of size bytes. end(length): its last bytes.
    BadTable without one."""
    table = blocks.SeekTable.parse(end(TAIL))
    if isinstance(table, int):
        if table > size:
            raise blocks.BadTable("shorter than its seek table")
        table = blocks.SeekTable.parse(end(table))
    return table


def looks_packed(kind, name, size) -> bool:
    """Stored.is_of_a_writer of the file of that size under name, for one
    request. Absent."""
    try:
        return _table(lambda length: kind.read(name, -length)[0], size).is_of_a_writer(size)
    except blocks.BadTable:
        return False


def _in_pieces(kind, fetch, cut, start, end):
    if kind.ahead:
        yield from downloads().stream(fetch, cut, start, end)
        return
    while start < end:
        stop = min(cut(start, PIECE), end)
        yield fetch(start, stop)
        start = stop
