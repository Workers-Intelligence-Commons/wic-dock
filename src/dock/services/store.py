"""What the dock's service does with files, over one kind (dock.ports.kind): find
them, read them as they were when found, and put each in place whole or not at
all.

A file is stored under its key, or compressed under its key and !.zst when
that is smaller (dock.domain.blocks), as the start of a large one tells. No
key can end so. A key that ends in .zst is always kept compressed.

Earlier versions ended the name of a compressed file in .zst alone, as the key
of a file kept as it is can end too. Such a file says which of the two it is
when it is found or listed: compressed when it has all that dock.domain.blocks gives a
file, and else the file of the key its name is. Nothing is changed in a store
but what a request changes."""

import contextlib
import errno
import hashlib
import heapq
import itertools
import logging
import re
import shutil
import tempfile
import threading
from collections import OrderedDict
from pathlib import Path

from .. import telemetry
from ..domain import blocks, records
from ..domain.errors import (
    CorruptFile,
    DigestMismatch,
    DockSettingError,
    Invalid,
    MissingFile,
    NoDockFolder,
    RecordTooLarge,
    Unavailable,
)
from ..domain.names import KEY, NAME, PLAIN_NAME
from ..files import lock_file, unlock_file
from ..ports.kind import Absent, Changed
from ..transfers import PIECE, downloads
from .ahead import Ahead
from .stored import OLD, PACKED, Stored, looks_packed

CONTENTS = "cache/files/"  # where the files named by their content are
CONTENT = re.compile(f"{CONTENTS}([0-9a-f]{{64}})")
TOLD = 200_000  # names from before the mark, known to be of a compressed file or not
LISTED = 256  # names taken at once from a list, whose files are looked at together
FRAMES_KEPT = 64  # original frames kept in memory for the ranges that follow (about 64 MB)
TABLES_KEPT = 4_000_000  # frames whose places in their files are kept in memory (about 64 MB)
CHECKED = 4096  # results known to match their sha256
WEIGHED = 16  # frames of an upload kept in both forms, to see whether it compresses; only the smaller form goes on
RECORD_MAX = 32 << 20  # bytes of a record as it is stored
RESULT_HEAD = re.compile(rb"([0-9a-f]{64}) ([^\n]*)\n")
PREFIX = re.compile(f"({PLAIN_NAME}/)*({PLAIN_NAME})?")  # how a key may start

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
    came (plain), compressed (packed), or both. Of both, the larger goes once
    WEIGHED frames came, so a large upload takes the room of one."""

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
        if self._plain and self._packed and len(self._packed.sizes) >= WEIGHED:
            stored, original = map(sum, zip(*self._packed.sizes, strict=True))
            self._drop("plain" if stored < original else "packed")

    def _drop(self, name):
        file = self._files.pop(name)
        Path(file.name).unlink()
        file.close()
        setattr(self, f"_{name}", None)

    def close(self) -> str:
        """No more bytes: the sha256 of those that came. packed: whether the
        compressed form is the one to keep."""
        self.stored = self._packed.close()[1] if self._packed else None
        self.packed = self.stored is not None and (self._plain is None or self.stored < self.bytes)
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
        what keeps other machines off the store (dock.adapters.claim), when the lock
        of that folder does not."""
        self.kind, self.folder, self.claim, self.record_max = kind, Path(folder), claim, record_max
        self._locks = [threading.Lock() for _ in range(256)]
        self._tables, self._frames = Kept(TABLES_KEPT, lambda table: table.count + 100), Kept(FRAMES_KEPT)
        self._ahead, self._checked = Ahead(), Kept(CHECKED)
        self._told, self._said = Kept(TOLD), Kept(TOLD)
        self._lock = None

    def open(self):
        """Take the store for this process, and remove what an earlier one
        was in the middle of writing when it stopped."""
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

    # Names that end in .zst, from before the service marked those of its compressed files

    def is_packed(self, name, size) -> bool:
        """Whether the file stored under name is the compressed one of a key,
        and not the own file of the key name is."""
        if name.endswith(PACKED) or not name.endswith(OLD):
            return name.endswith(PACKED)
        told = self._told.get(name)
        if told is None or told[0] != size:
            try:
                told = size, looks_packed(self.kind, name, size)
            except Absent:
                return False
            self._told.put(name, told)
        return told[1]

    def _old(self, name) -> Stored:
        """The file under a name that ends in .zst and has no mark, as what it
        is: compressed, or the own file of the key name is. When it is not
        certain to be compressed it is its own. Absent, Changed."""
        stored = Stored(self.kind, name, packed=True)
        stored.packed = self._tables.get((name, stored.version)) is not None or stored.is_of_a_writer()
        if stored.packed:
            self._tabled(stored)
        return stored

    def _is_of(self, key, name) -> bool:
        """Whether the file under name, one of _names(key), is key's."""
        if name.endswith(PACKED) or not name.endswith(OLD):
            return True
        try:
            return self._old(name).packed == (name != key)
        except (Absent, Changed):
            return False

    @staticmethod
    def _names(key) -> tuple[str, str, str]:
        """The names the file of key can be stored under, the one that is read
        first when a stop left two."""
        return key + PACKED, key + OLD, key

    # Finding

    def page(self, prefix, after, limit) -> tuple[list[dict], str | None]:
        """The first limit files whose key starts with prefix and sorts after
        `after`, and what the next page asks after."""
        found = []
        for key, size in self._keys(prefix, after, min(limit + 1, LISTED)) if PREFIX.fullmatch(prefix) else ():
            if len(found) == limit:
                return found, found[-1]["key"]
            found.append({"key": key, "stored_bytes": size})
        return found, None

    def _found(self, prefix, after, many):
        """(name, size, whether it is a compressed file's) of the names in a
        store, many of them looked at together."""
        for names in itertools.batched(self.kind.walk(prefix, after if KEY.fullmatch(after) else ""), many):
            yield from ((*one, packed) for one, packed in zip(names, self.are_packed(names)))

    def are_packed(self, names) -> list[bool]:
        """is_packed for each (name, size), several asked at once of a kind
        that waits."""
        asked = [one for one in names if one[0].endswith(OLD) and not one[0].endswith(PACKED)]
        if self.kind.ahead and len(asked) > 1:
            for _ in downloads().in_order(lambda one: self.is_packed(*one), asked):
                pass
        return [self.is_packed(*one) for one in names]

    def _keys(self, prefix, after, many=LISTED):
        """(key, stored size) in the order of the keys. The kind gives the
        names files are stored under in theirs, where an old name's .zst can
        put it after longer ones: a.zst comes after a-b and a.json. A key
        waits here until no smaller one can still come: only a start of the
        name now read can be one."""
        waiting = []
        for name, size, packed in self._found(prefix, after, many):
            smaller = [name[:i] for i, character in enumerate(name)
                       if character in "-." and name[:i] + OLD >= name]
            while waiting and not any(start <= waiting[0][0] for start in smaller):
                yield self._next(waiting)
            marked = name.endswith(PACKED)
            key = name.removesuffix(PACKED if marked else OLD) if packed else name
            if KEY.fullmatch(key) and key.startswith(prefix) and key > after:
                heapq.heappush(waiting, (key, not marked, not packed, size))
        while waiting:
            yield self._next(waiting)

    @staticmethod
    def _next(waiting):
        key, *_, size = heapq.heappop(waiting)
        while waiting and waiting[0][0] == key:  # several names, while a file is replaced: as _names has them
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
            lone = None
            # the first name again after the last: a file replaced meanwhile may have gone from one to the other
            for name in (*self._names(key), key + PACKED):
                try:
                    if name.endswith(PACKED) or not name.endswith(OLD):
                        return self.named(name)
                    found = self._old(name)
                    if found.packed == (name != key):
                        return found
                    lone = name
                except Absent:
                    continue
                except Changed:
                    break
            else:
                if lone == key + OLD:
                    self._say(f"{key} is not on the dock. {lone} is, as a file of its own: if an earlier version of the "
                              f"dock had compressed {key}, that is what is left of it")
                raise MissingFile(f"{key} is not on the dock")
        raise Unavailable(f"{key} is replaced again and again")

    def with_file(self, key, use, find=None):
        """use(the file under key), again when the file was replaced or
        removed before use had its first bytes."""
        for _ in range(5):
            try:
                return use((find or self.find)(key))
            except (Absent, Changed):
                continue
        raise Unavailable(f"{key} is replaced again and again")

    def named(self, name) -> Stored:
        """The file stored under that very name. Absent, Changed."""
        stored = Stored(self.kind, name)
        if stored.packed:
            self._tabled(stored)
        return stored

    def _tabled(self, stored):
        """Give the file its table, kept from the last time it was read."""
        table = self._tables.get((stored.name, stored.version))
        if table is None:
            self._tables.put((stored.name, stored.version), stored.table)
        else:
            stored.table = table

    def _say(self, message):
        """Refuse for want of a file, and write it once for who runs the dock."""
        if self._said.get(message) is None:
            self._said.put(message, True)
            log.warning(message)
            telemetry.event("file not readable as the dock's", level=logging.WARNING)
        raise MissingFile(message)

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

    def gather_for(self, key):
        """What gathers the file of key, for keep."""
        return self.gather(plain=not key.endswith(OLD))

    def keep(self, key, gathered, sha256=None) -> dict:
        """Put what gather_for(key) gathered in place under key: the reference
        that names it. DigestMismatch when it is not what sha256 says, or what the key
        does when it names a content, and nothing changes."""
        found = gathered.close()
        for said in (sha256, CONTENT.fullmatch(key) and key.removeprefix(CONTENTS)):
            if said and found != said:
                raise DigestMismatch(f"the {gathered.bytes} bytes received have the sha256 {found}, not {said}")
        name = key + PACKED if gathered.packed else key
        with self._lock_of(key):  # two writers must not each remove the other's name
            self.place(name, gathered.path("packed" if gathered.packed else "plain"))
            self._remove_other(key, name)
        return {"key": key, "sha256": found, "bytes": gathered.bytes}

    def replace(self, key, path):
        """Put the compressed file at path in place under key."""
        with self._lock_of(key):
            self.place(key + PACKED, path)
            self._remove_other(key, key + PACKED)

    def _lock_of(self, key):
        """The same for the keys whose files can take the same names."""
        while key.endswith(OLD):
            key = key.removesuffix(OLD)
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
        for other in self._names(key):
            if other != name and self._is_of(key, other):
                self.kind.delete(other)

    def delete(self, key):
        with self._lock_of(key):
            self._remove_other(key)

    # Records

    def put_record(self, key, record: dict) -> dict:
        if CONTENT.fullmatch(key):
            raise Invalid(f"{key} names a content by its sha256: a record is not one")
        record, data = records.sealed(record, self.record_max)
        with self.gather_for(key) as gathered:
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
        with self.gather_for(key) as whole, open(gathered.path("plain"), "rb") as data:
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
