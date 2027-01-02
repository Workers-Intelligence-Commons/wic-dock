"""Dock kinds: where a dock keeps its files. A file is named by a key,
'/'-separated parts such as models/<name>/config.json, and a kind supplies
these operations on them, nothing else; compression, the records and the runs
are built above them, alike for every kind:

    write(key, source)                write a whole file, from bytes or a local
                                      file, replacing one already there. It is
                                      on the disk, name included, or held by S3
                                      when it returns, and the local file is
                                      gone
    read(key, start=0, length=None)   (bytes, version): length bytes from start
                                      (start < 0: that many from the end; length
                                      None: up to the end; fewer when the file
                                      ends first) and the file's version
    look(key)                         (size, version) of the file, without reading it
    list(prefix)                      {key: size} of the files whose key starts
                                      with prefix and has no '/' after it, and
                                      of each folder holding others once, as
                                      its key ending in '/' with size None, so a
                                      folder's sub-folders are found without
                                      listing all their files
    walk(prefix, after="")            (key, size) of the files whose key starts
                                      with prefix and sorts after `after`, in
                                      the order of their keys, as they are found
    delete(key)                       remove a file; nothing when absent
    ready()                           nothing when the files can be reached
    recover()                         remove what a service that died left of
                                      its own writes; called by the one service
                                      of the store before anything else

A kind changes no file but the one it is asked to write or delete.

One key may be a file and the folder of others, whatever the kind and
whatever came first.

A version is a string the kind gives and compares, nothing more: the
file's ETag on S3, its file number, time and size in a folder. It changes
whenever the file is replaced.

Failures: Absent (read or look of a key with no file), OSError with
ENAMETOOLONG for a name the kind cannot hold. Anything else is what the folder
or the bucket raised (OSError, botocore's errors): a write is then not known to
be stored, and leaves no partial file under the key."""

from collections.abc import Iterator
from pathlib import Path
from typing import Protocol


class Absent(Exception):
    """No file under that key."""


class Changed(Exception):
    """The file is no longer at the version it was found at."""


class Kind(Protocol):
    ahead: bool  # whether a read waits so long that several are worth keeping in flight (dock.services.ahead)

    def write(self, key: str, source: bytes | Path) -> None: ...

    def read(self, key: str, start: int = 0, length: int | None = None) -> tuple[bytes, str]: ...

    def look(self, key: str) -> tuple[int, str]: ...

    def list(self, prefix: str) -> dict[str, int | None]: ...

    def walk(self, prefix: str, after: str = "") -> Iterator[tuple[str, int]]: ...

    def delete(self, key: str) -> None: ...

    def ready(self) -> None: ...

    def recover(self) -> None: ...
