"""What the dock's service does with files, over one kind (dock.kinds): find
them, read them as they were when found, and put each in place whole or not at
all.

A file is stored under its key, or compressed under its key and .zst when that
is smaller (dock.blocks). A key that itself ends in .zst is always kept
compressed, so the two never stand for one another. Docks filled before this
service kept one that does not shrink as it is: those are found and stored
again when such a dock is first opened, and the store's format is then written
down in it."""

import contextlib
import errno
import hashlib
import heapq
import logging
import re
import shutil
import tempfile
import threading
from collections import OrderedDict
from compression import zstd
from pathlib import Path

from . import blocks, records
from .ahead import Ahead
from .errors import (CorruptFile, DigestMismatch, DockSettingError, Invalid, MissingFile, NoDockFolder, RecordTooLarge,
                     Unavailable)
from .files import lock_file, unlock_file
from .kinds import Absent, Changed
from .names import KEY, NAME, PLAIN_NAME
from .stored import PACKED, Stored
from .transfers import PIECE, downloads

CONTENTS = "cache/files/"  # where the files named by their content are
CONTENT = re.compile(f"{CONTENTS}([0-9a-f]{{64}})")
FORMAT, FORMAT_NOW = ".dock-format", b"2\n"  # the name says no key: 2 is a store where every name ending in .zst is a
# compressed file's
FRAMES_KEPT = 64  # original frames kept in memory for the ranges that follow (about 64 MB)
TABLES_KEPT = 4_000_000  # frames whose places in their files are kept in memory (about 64 MB)
CHECKED = 4096  # results known to match their sha256
RECORD_MAX = 32 << 20  # bytes of a record as it is stored
RESULT_HEAD = re.compile(rb"([0-9a-f]{64}) ([^\n]*)\n")
PREFIX = re.compile(f"({PLAIN_NAME}/)*({PLAIN_NAME})?")  # how a key may start
ZSTD = b"\x28\xb5\x2f\xfd"  # the first bytes of a zstd file

log = logging.getLogger("dock")


class Kept:
    """The last values used by key, as many as weigh `size` together, for
    several threads."""

    def __init__(self, size, weigh=lambda value: 1):
        self.size, self.weigh, self._weight = size, weigh, 0
        self._values, self._lock = OrderedDict(), threading.Lock()

    def get(self, key):
        with self._lock:
            if key in self._values:
                self._values.move_to_end(key)
            return self._values.get(key)

    def put(self, key, value):
        with self._lock:
            self._remove(key)
            self._values[key] = value
            self._weight += self.weigh(value)
            while self._weight > self.size:
                self._remove(next(iter(self._values)))

    def drop(self, test):
        with self._lock:
            for key in [key for key in self._values if test(key)]:
                self._remove(key)

    def _remove(self, key):
        if key in self._values:
            self._weight -= self.weigh(self._values.pop(key))


class Gathered:
    """Bytes on their way to the dock, in files of its own folder: as they
    came (plain) and compressed (packed), or one of the two."""

    def __init__(self, folder, plain=True, packed=True):
        self.digest, self.bytes = hashlib.sha256(), 0
        self._files = {}
        try:
            for name, wanted in (("plain", plain), ("packed", packed)):
                if wanted:
                    self._files[name] = tempfile.NamedTemporaryFile(dir=folder, delete=False)
        except BaseException:
            self.discard()
            raise
        self._plain = self._files.get("plain")
        self._packed = blocks.Writer(self._files["packed"]) if packed else None

    def write(self, data):
        self.digest.update(data)
        self.bytes += len(data)
        if self._plain:
            self._plain.write(data)
        if self._packed:
            self._packed.write(data)

    def close(self) -> str:
        """No more bytes: the sha256 of those that came."""
        self.stored = self._packed.close()[1] if self._packed else None
        for file in self._files.values():
            file.close()
        return self.digest.hexdigest()

    def path(self, name) -> Path | None:
        return Path(self._files[name].name) if name in self._files else None

    def discard(self):
        for file in self._files.values():
            try:
                file.close()
            except OSError:
                pass  # what it still had to write found no room, and is not wanted
            Path(file.name).unlink(missing_ok=True)


class Store:
    def __init__(self, kind, folder, claim=None, record_max=RECORD_MAX):
        """folder: one of this machine's own, where bytes are gathered. claim:
        what keeps other machines off the store (dock.claim), when the lock
        of that folder does not."""
        self.kind, self.folder, self.claim, self.record_max = kind, Path(folder), claim, record_max
        self._locks = [threading.Lock() for _ in range(256)]
        self._tables, self._frames = Kept(TABLES_KEPT, lambda table: table.count + 100), Kept(FRAMES_KEPT)
        self._ahead, self._checked = Ahead(), Kept(CHECKED)
        self._as_they_are = set()  # names ending in .zst whose file is not a compressed one, in an older store
        self._lock = None

    def open(self):
        """Take the store for this process, and remove or finish what an
        earlier one was in the middle of when it stopped."""
        self.kind.ready()
        self.folder.mkdir(parents=True, exist_ok=True)
        self._lock = lock_file(self.folder.with_name(f"{self.folder.name}.lock"))
        if self._lock is None:
            raise DockSettingError("another dock service already runs on this store")
        try:
            if self.claim is not None:
                self.claim.take()
            for left in self.folder.iterdir():
                left.unlink()
            self.kind.recover()
            self._bring_up_to_date()
        except BaseException:
            self.close()
            raise

    def close(self):
        if self._lock is not None:
            try:
                if self.claim is not None:
                    self.claim.leave()
            finally:
                unlock_file(self._lock)
                self._lock = None

    def ready(self):
        """Unavailable unless the files can be reached: a folder that is gone
        must not read as one that holds nothing."""
        try:
            self.kind.ready()
        except NoDockFolder:
            raise Unavailable("the dock's files cannot be reached") from None

    def held(self):
        """Unavailable once this service may no longer be the only one that
        writes in the store."""
        if self.claim is not None and not self.claim.held():
            raise Unavailable("the dock could not make sure that it alone writes in its store")

    # A store filled before this service

    def _bring_up_to_date(self):
        try:
            found = self.kind.read(FORMAT)[0]
        except Absent:
            found = b""
        if found == FORMAT_NOW:
            return
        if found:
            raise DockSettingError(f"the store says it has the format {found[:20]!r}, which this version of the dock "
                                   f"does not know")
        names = [name for name, _ in self.kind.walk("") if name.endswith(PACKED) and KEY.fullmatch(name)]
        if names:
            log.info("the store was filled before this version of the dock: looking at %d files once", len(names))
        asked = downloads().in_order(self._is_as_it_is, names) if self.kind.ahead else map(self._is_as_it_is, names)
        self._as_they_are = {name for name, as_it_is in zip(names, asked) if as_it_is}
        try:
            for name in sorted(self._as_they_are):
                self._store_again(name)
            self.kind.write(FORMAT, FORMAT_NOW)
        except Exception:  # each is still read, and listed under its key; the next start tries again
            log.exception("%d files of the store could not be stored again", len(self._as_they_are))

    def _is_as_it_is(self, name) -> bool:
        """Whether the file stored under a name ending in .zst is that key's
        own, stored as it is, and not the compressed file of the key before the
        .zst. A compressed file that lost its end is still that key's."""
        try:
            Stored(self.kind, name).table
            return False
        except (Absent, Changed):
            return False
        except CorruptFile:
            pass
        found = Stored(self.kind, name, packed=False)
        if found.raw(0, len(ZSTD)) != ZSTD:
            return True
        try:  # packed by its writer, so whole, and not cut in the frames of a compressed file
            if zstd.get_frame_info(found.raw(0, 32)).decompressed_size == blocks.FRAME:
                return False
            reader, ended = zstd.ZstdDecompressor(), False
            for piece in found.pieces():
                while piece:
                    if reader.eof:
                        reader = zstd.ZstdDecompressor()
                    reader.decompress(piece, max_length=PIECE)
                    while not reader.eof and not reader.needs_input:
                        reader.decompress(b"", max_length=PIECE)
                    piece = reader.unused_data if reader.eof else b""
            return reader.eof
        except zstd.ZstdError:
            return False

    def _store_again(self, name):
        """Store the file of a key ending in .zst, kept as it is under that
        name, as this service stores it."""
        with self.gather(plain=False) as gathered:
            for piece in Stored(self.kind, name, packed=False).pieces():
                gathered.write(piece)
            gathered.close()
            self.place(name + PACKED, gathered.path("packed"))
        self.kind.delete(name)
        self._as_they_are.discard(name)

    # Finding

    def page(self, prefix, after, limit) -> tuple[list[dict], str | None]:
        """The first limit files whose key starts with prefix and sorts after
        `after`, and what the next page asks after."""
        found = []
        for key, size in self._keys(prefix, after) if PREFIX.fullmatch(prefix) else ():
            if len(found) == limit:
                return found, found[-1]["key"]
            found.append({"key": key, "stored_bytes": size})
        return found, None

    def _keys(self, prefix, after):
        """(key, stored size) in the order of the keys. The kind gives the
        names files are stored under in theirs, where a name's .zst can put
        it after longer ones: a.zst comes after a-b and a.json. A key waits
        here until no smaller one can still come: only a start of the name
        now read can be one."""
        waiting = []
        for name, size in self.kind.walk(prefix, after if KEY.fullmatch(after) else ""):
            smaller = [name[:i] for i, character in enumerate(name)
                       if character in "-." and name[:i] + PACKED >= name]
            while waiting and not any(start <= waiting[0][0] for start in smaller):
                yield self._next(waiting)
            packed = name.endswith(PACKED) and name not in self._as_they_are
            key = name.removesuffix(PACKED) if packed else name
            if KEY.fullmatch(key) and key.startswith(prefix) and key > after:
                heapq.heappush(waiting, (key, not packed, size))
        while waiting:
            yield self._next(waiting)

    @staticmethod
    def _next(waiting):
        key, _, size = heapq.heappop(waiting)
        while waiting and waiting[0][0] == key:  # both names, while a file is replaced: the compressed one is read
            heapq.heappop(waiting)
        return key, size

    def folders(self, prefix) -> list[str]:
        if not PREFIX.fullmatch(prefix):
            return []
        names = (key[len(prefix):-1] for key in self.kind.list(prefix) if key.endswith("/"))
        return sorted(name for name in names if NAME.fullmatch(name))

    def find(self, key) -> Stored:
        """The file under key now. MissingFile without one."""
        for _ in range(5):
            # the compressed name again after the plain one: a file replaced meanwhile may have gone from one to the
            # other
            names = (key + PACKED,) if key.endswith(PACKED) else (key + PACKED, key, key + PACKED)
            for name in names:
                if name in self._as_they_are:
                    continue
                try:
                    return self.named(name)
                except Absent:
                    continue
                except Changed:
                    break
            else:
                if key in self._as_they_are:
                    with contextlib.suppress(Absent):
                        return Stored(self.kind, key, packed=False)
                raise MissingFile(f"{key} is not on the dock")
        raise Unavailable(f"{key} is replaced again and again")

    def named(self, name) -> Stored:
        """The file stored under that very name. Absent, Changed."""
        stored = Stored(self.kind, name)
        if stored.packed:
            table = self._tables.get((name, stored.version))
            if table is None:
                self._tables.put((name, stored.version), stored.table)
            else:
                stored.table = table
        return stored

    def part(self, stored, start, end):
        """The original bytes of a file from start to end, for a reader that
        may ask for those that follow: the frames that hold them are kept a
        while, and those after them requested ahead from a kind that waits."""
        if not stored.packed:
            yield from stored.pieces(start, end)
            return
        for at in range(start, end, PIECE):
            yield self._framed(stored, at, min(PIECE, end - at))

    def _framed(self, stored, start, length) -> bytes:
        file, table = (stored.name, stored.version), stored.table
        wanted = table.frames(start, length)
        found = {i: self._frames.get((file, i)) for i in wanted}
        missing = [i for i in wanted if found[i] is None]
        if missing:
            first, last = missing[0], missing[-1]
            if stored.kind.ahead:
                first, last = self._ahead.cover(table, first, last)
                data = self._ahead.fetch(file, table, first, last, stored.raw)
            else:
                data = stored.raw(table.stored[first], table.stored[last + 1] - table.stored[first])
            for i in range(first, last + 1):
                if found.get(i) is None:
                    above = table.stored[first]
                    frame = stored.frame(i, data[table.stored[i] - above:table.stored[i + 1] - above])
                    self._frames.put((file, i), frame)
                    if i in found:
                        found[i] = frame
        elif stored.kind.ahead:
            self._ahead.reached(file, table, wanted[-1], stored.raw)
        at = start - table.original[wanted[0]]
        return b"".join(found[i] for i in wanted)[at:at + length]

    # Storing

    @contextlib.contextmanager
    def gather(self, **how):
        gathered = Gathered(self.folder, **how)
        try:
            yield gathered
        finally:
            gathered.discard()

    def keep(self, key, gathered, sha256=None) -> dict:
        """Put what was gathered in place under key: the reference that names
        it. DigestMismatch when it is not what sha256 says, or what the key
        does when it names a content, and nothing changes."""
        found = gathered.close()
        for said in (sha256, CONTENT.fullmatch(key) and key.removeprefix(CONTENTS)):
            if said and found != said:
                raise DigestMismatch(f"the {gathered.bytes} bytes received have the sha256 {found}, not {said}")
        packed = key.endswith(PACKED) or gathered.stored < gathered.bytes
        name = key + PACKED if packed else key
        with self._lock_of(key):  # two writers must not each remove the other's name
            if name in self._as_they_are:  # another key's file is there
                self._store_again(name)
            self.place(name, gathered.path("packed" if packed else "plain"))
            self._remove_other(key, name)
        return {"key": key, "sha256": found, "bytes": gathered.bytes}

    def _lock_of(self, key):
        """The same for the keys whose files can take the same names."""
        while key.endswith(PACKED):
            key = key.removesuffix(PACKED)
        return self._locks[hash(key) % len(self._locks)]

    def place(self, name, path):
        """The local file at path moved to the dock under that very name. It
        is on the disk, or held by S3, when this returns."""
        try:
            self.kind.write(name, path)
        except OSError as error:
            if error.errno == errno.ENAMETOOLONG:
                raise Invalid(f"{name.removesuffix(PACKED)} is too long a name") from None
            raise

    def _remove_other(self, key, name=None):
        """Remove the file of key from every name but the one given."""
        for other in (key + PACKED, key):
            if other == name or (other in self._as_they_are) != (other == key and key.endswith(PACKED)):
                continue
            self.kind.delete(other)
            self._as_they_are.discard(other)

    def delete(self, key):
        with self._lock_of(key):
            self._remove_other(key)

    # Records

    def put_record(self, key, record: dict) -> dict:
        if CONTENT.fullmatch(key):
            raise Invalid(f"{key} names a content by its sha256: a record is not one")
        record, data = records.sealed(record, self.record_max)
        with self.gather() as gathered:
            gathered.write(data)
            self.keep(key, gathered)
        return record

    def find_record(self, key) -> Stored:
        """The file under key, once it is known to be no larger than a record
        may be."""
        stored = self.find(key)
        if max(stored.size, stored.stored) > self.record_max:
            raise RecordTooLarge(f"{key} is a file of {stored.size} bytes, and a record has at most "
                                 f"{self.record_max}: ask for it as a file")
        return stored

    def get_record(self, key) -> dict:
        for _ in range(5):
            try:
                return records.opened(key, b"".join(self.find_record(key).pieces()))
            except (Absent, Changed):
                continue  # replaced while it was read
        raise Unavailable(f"{key} is replaced again and again")

    # Results: a file whose first line gives the sha256 of the bytes after it and what made them

    def keep_result(self, key, gathered, made_by) -> dict:
        sha256 = gathered.close()
        with self.gather() as whole, open(gathered.path("plain"), "rb") as data:
            whole.write(f"{sha256} {made_by or ''}\n".encode())
            shutil.copyfileobj(data, whole, PIECE)
            self.keep(key, whole)
        return {"key": key, "sha256": sha256, "bytes": gathered.bytes}

    def result(self, key) -> tuple[Stored, int, str | None]:
        """(the file of the result, where its bytes start in it, what made
        them), once they were checked against their sha256. Each file is
        checked once. Absent or Changed when it is replaced meanwhile."""
        stored = self.find(key)
        known = self._checked.get((stored.name, stored.version))
        if known is None:
            pieces = iter(stored.pieces())
            first = next(pieces, b"")
            head = RESULT_HEAD.match(first)
            if head is None:
                raise CorruptFile(f"{key} is not a result")
            digest = hashlib.sha256(memoryview(first)[head.end():])
            for piece in pieces:
                digest.update(piece)
            if digest.hexdigest() != head[1].decode():
                raise CorruptFile(f"{key} does not match its sha256")
            known = head.end(), head[2].decode("utf-8", "replace") or None
            self._checked.put((stored.name, stored.version), known)
        return stored, *known
