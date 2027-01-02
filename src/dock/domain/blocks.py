"""Compressed files a range of which can be read without the rest: zstd's
seekable format.

The bytes are cut into blocks of FRAME bytes (the last one shorter), each
compressed alone as one zstd frame, so any byte range is read by reading
and decompressing only the frames that hold it. After the frames comes
the seek table, a skippable frame that plain zstd ignores: each frame's
compressed and original sizes (two little-endian 32-bit numbers), then the
number of frames, a descriptor byte (0: no per-frame checksums) and the
format's magic number. The whole file is ordinary zstd: `zstd -d` gives
back the original bytes.

Every frame holds about FRAME bytes, whatever the file.

Writer compresses while the bytes come. SeekTable reads a file's table and
says which compressed bytes hold a range.
"""

import bisect
import io
import itertools
import struct
from array import array
from compression import zstd

FRAME = 1 << 20  # original bytes per frame: the unit a range read decompresses
LEVEL = 3  # zstd's own default
SKIPPABLE = 0x184D2A5E  # the magic number of the skippable frame holding the seek table
SEEKABLE = 0x8F92EAB1  # the seekable format's magic number, last in the file
FOOTER = 9  # number of frames (4 bytes), descriptor (1), magic (4)


class BadTable(ValueError):
    """The end of a file is not a seek table this module writes."""


class BadFrame(ValueError):
    """A frame does not hold what its file's table says."""


class Writer:
    """Bytes written into out (a binary file open for writing) as seekable
    zstd, compressed as they come: write() any number of times, then
    close(), which writes the seek table and gives (original size, stored
    size)."""

    def __init__(self, out):
        self.out = out
        self.sizes = []  # (compressed, original) of every frame written
        self._block = bytearray()  # bytes not yet a whole frame

    def write(self, data):
        data = memoryview(data)
        while data:
            taken = min(len(data), FRAME - len(self._block))
            self._block += data[:taken]
            data = data[taken:]
            if len(self._block) == FRAME:
                self._compress()

    def close(self):
        if self._block:
            self._compress()
        table = b"".join(struct.pack("<II", *sizes) for sizes in self.sizes)
        table += struct.pack("<IBI", len(self.sizes), 0, SEEKABLE)
        self.out.write(struct.pack("<II", SKIPPABLE, len(table)) + table)
        return sum(original for _, original in self.sizes), sum(stored for stored, _ in self.sizes) + 8 + len(table)

    def _compress(self):
        frame = zstd.compress(self._block, LEVEL)
        self.out.write(frame)
        self.sizes.append((len(frame), len(self._block)))
        self._block.clear()


def compressed(data: bytes) -> bytes:
    """data as a whole seekable zstd file, in memory."""
    out = io.BytesIO()
    writer = Writer(out)
    writer.write(data)
    writer.close()
    return out.getvalue()


def frame(data, size) -> bytes:
    """The original bytes of one frame, which its table says are size bytes.
    BadFrame when they are not, found without decompressing more than that."""
    reader = zstd.ZstdDecompressor()
    try:
        original = reader.decompress(data, max_length=size + 1)
    except zstd.ZstdError as error:
        raise BadFrame(f"not zstd: {error}") from None
    if len(original) != size or not reader.eof:
        raise BadFrame(f"not the {size} bytes its table says")
    return original


class SeekTable:
    """Where each frame of a seekable zstd file starts, in the file (stored)
    and in the original bytes (original), and after the last one, where they
    end."""

    def __init__(self, sizes):
        """sizes: the compressed then the original size of each frame, one
        after the other."""
        self.stored = array("Q", itertools.accumulate(sizes[0::2], initial=0))
        self.original = array("Q", itertools.accumulate(sizes[1::2], initial=0))

    @property
    def count(self) -> int:
        return len(self.stored) - 1

    @property
    def size(self) -> int:
        """The original bytes' length."""
        return self.original[-1]

    def is_of_a_writer(self, length) -> bool:
        """Whether it can be the table of a file of that length that Writer
        made: nothing beside its frames, and each of FRAME bytes but the last."""
        sizes = [after - before for before, after in itertools.pairwise(self.original)]
        return (self.stored[-1] + self.tail(self.count) == length and all(size == FRAME for size in sizes[:-1])
                and all(0 < size <= FRAME for size in sizes[-1:]))

    @staticmethod
    def tail(frames: int) -> int:
        """The bytes at the end of a file that hold a table of that many frames."""
        return 8 + 8 * frames + FOOTER

    @classmethod
    def parse(cls, end: bytes) -> "SeekTable | int":
        """The table at the end of a file, from its last bytes (at least
        FOOTER of them), or the number of last bytes needed when end is
        too short. BadTable when they are not a seek table."""
        if len(end) < FOOTER:
            raise BadTable("shorter than a seek table's footer")
        frames, descriptor, magic = struct.unpack("<IBI", end[-FOOTER:])
        if magic != SEEKABLE or descriptor != 0:
            raise BadTable("no seek table at the end")
        need = cls.tail(frames)
        if len(end) < need:
            return need
        skippable, length = struct.unpack("<II", end[-need:][:8])
        if skippable != SKIPPABLE or length != need - 8:
            raise BadTable("the seek table's frame is not whole")
        return cls(struct.unpack(f"<{2 * frames}I", end[len(end) - need + 8:-FOOTER]))

    def frames(self, start: int, length: int) -> range:
        """The frames holding original bytes [start, start + length)."""
        if length <= 0 or start >= self.size:
            return range(0)
        first = bisect.bisect_right(self.original, start) - 1
        last = bisect.bisect_left(self.original, min(start + length, self.size)) - 1
        return range(first, last + 1)
