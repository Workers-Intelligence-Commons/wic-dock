"""The kind of dock that keeps its files in a local folder (dock.ports.kind)."""

import contextlib
import errno
import heapq
import os
import shutil
import stat
import tempfile
import threading
from pathlib import Path

from ..domain.errors import NoDockFolder
from ..files import sync_file, sync_folder
from ..ports.kind import Absent

INSIDE = ".self"  # in a folder that has the name of a file, that file; no key can end with it
BESIDE = ".beside"  # the folder of the files whose key goes on after another file's


class Folder:
    """A dock's files under one local folder, each key a path below it. No
    file is ever moved to make room for another. So the file of a key that is
    a folder already is in that folder, as INSIDE, and the file of a key below
    another file is under BESIDE, where every file is an INSIDE.

    A linked folder is read when a key names it, and no list goes into it."""

    ahead = False  # whether a read waits so long that several are worth keeping in flight (dock.services.ahead)

    def __init__(self, root):
        self.root = Path(root)
        self.beside, self.partial = self.root / BESIDE, self.root / ".local" / "partial"
        self._shaping = threading.Lock()  # held while folders and names appear or go

    def __repr__(self):
        return f"Folder({str(self.root)!r})"

    def _path(self, key):
        return self.root.joinpath(*key.split("/"))

    def _path_beside(self, key):
        return self.beside.joinpath(*key.split("/"), INSIDE)

    def write(self, key, source):
        self.ready()  # gone, for example a disk no longer there: a new one would hide it
        try:
            if isinstance(source, bytes):
                data = source
                self.partial.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=self.partial, delete=False) as out:
                    source = out.name
                    out.write(data)
            sync_file(source)
            with self._shaping:
                path, other, made = self._path(key), self._path_beside(key), []
                try:
                    try:
                        _make(path.parent, made)
                        target = path / INSIDE if path.is_dir() else path
                    except (FileExistsError, NotADirectoryError):  # below a file
                        target, other = other, None
                        _make(target.parent, made)
                    _into_place(source, target)
                    if other is not None and _removed(other):  # what was above it is a file no more
                        self._prune(other.parent)
                except BaseException:
                    for folder in reversed(made):
                        with contextlib.suppress(OSError):
                            folder.rmdir()
                    raise
        finally:
            if not isinstance(source, bytes):
                Path(source).unlink(missing_ok=True)
        for folder in (target.parent, *(one.parent for one in reversed(made))):
            sync_folder(folder)

    def recover(self):
        for left in self.partial.glob("*"):
            left.unlink()

    def _asked(self, key, ask):
        """ask(the path of the file under key)."""
        path = self._path(key)
        for one in (path, self._path_beside(key), path):  # again: it may have gone from one to the other meanwhile
            try:
                return ask(one / INSIDE if one.is_dir() else one)
            except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
                continue
            except OSError as error:
                if error.errno != errno.ENAMETOOLONG:
                    raise
        raise Absent(key)

    def read(self, key, start=0, length=None):
        def read(path):
            with open(path, "rb") as file:
                found = os.fstat(file.fileno())
                file.seek(max(0, found.st_size + start) if start < 0 else start)
                return (file.read() if length is None else file.read(length)), _version(found)
        return self._asked(key, read)

    def look(self, key):
        found = self._asked(key, os.stat)
        if not stat.S_ISREG(found.st_mode):
            raise Absent(key)
        return found.st_size, _version(found)

    def list(self, prefix):
        found = {}
        folder, slash, _ = prefix.rpartition("/")
        for root in (self.beside, self.root):
            for name, path, is_folder in _entries(root / folder):
                key = folder + slash + name
                if not key.startswith(prefix):
                    continue
                if is_folder:
                    if any(True for _ in self.walk(key)):  # one that holds no file is not there for a caller
                        found[key] = None
                elif (size := _size(path)) is not None:
                    found[key] = size
        return found

    def walk(self, prefix, after=""):
        folder, slash, _ = prefix.rpartition("/")
        last = None
        for key, size in heapq.merge(*(_walk(root / folder, folder + slash, prefix, after)
                                       for root in (self.root, self.beside)), key=lambda one: one[0]):
            if key != last:
                yield key, size
            last = key

    def delete(self, key):
        path, done = self._path(key), []
        with self._shaping:
            for target in (path / INSIDE if path.is_dir() else path, self._path_beside(key)):
                if _removed(target):
                    self._prune(target.parent)
                    done.append(target.parent)
        for folder in done:
            while not folder.is_dir():  # it went too: that is a change of the one above
                folder = folder.parent
            sync_folder(folder)

    def _prune(self, folder):
        """Remove the folder and those above it that hold nothing any more. A
        linked one stays, and those above it: it is no folder to rmdir."""
        while folder not in (self.root, self.beside):
            try:
                folder.rmdir()
            except OSError as error:
                if error.errno != errno.ENOENT:
                    return
            folder = folder.parent

    def ready(self):
        if not self.root.is_dir():
            raise NoDockFolder(f"{self.root} does not exist")


def _make(folder, made):
    """Make the folder and those above it. made: those that were not there."""
    if folder.is_dir():
        return
    if folder.exists():
        raise FileExistsError(folder)
    _make(folder.parent, made)
    folder.mkdir()
    made.append(folder)


def _removed(path) -> bool:
    """Whether a file was there to remove."""
    try:
        path.unlink()
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError as error:
        if error.errno == errno.ENAMETOOLONG:
            return False
        raise
    return True


def _walk(directory, above, prefix, after):
    for name, path, is_folder in sorted(_entries(directory)):
        key = above + name
        if is_folder:
            if not os.path.islink(path) and key.startswith(prefix) and (key > after or after.startswith(key)):
                yield from _walk(path, key, prefix, after)
        elif key.startswith(prefix) and key > after and (size := _size(path)) is not None:
            yield key, size


def _into_place(source, target):
    try:
        os.replace(source, target)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        # another file system: copied beside its place first
        with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".partial-", delete=False) as out:
            try:
                with open(source, "rb") as file:
                    shutil.copyfileobj(file, out, 1 << 20)
                out.flush()
                os.fsync(out.fileno())
                os.replace(out.name, target)
            finally:
                Path(out.name).unlink(missing_ok=True)


def _entries(directory) -> list:
    """(name, path, whether it is a folder) of what a folder holds that may be
    the dock's: a folder's name ends with '/', as its keys go on, and a file in
    the folder of its name is given too. A name starting with '.' is a lock, a
    partial file or this machine's own folder. Nothing for a folder that is not
    there."""
    found = []
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                if entry.name.startswith("."):
                    continue
                if entry.is_dir():
                    found.append((entry.name + "/", entry.path, True))
                    if os.path.exists(inside := os.path.join(entry.path, INSIDE)):
                        found.append((entry.name, inside, False))
                else:
                    found.append((entry.name, entry.path, False))
    except (FileNotFoundError, NotADirectoryError):
        pass
    except OSError as error:
        if error.errno != errno.ENAMETOOLONG:
            raise
    return found


def _size(path) -> int | None:
    """None for a file that was removed meanwhile."""
    try:
        return os.stat(path).st_size
    except (FileNotFoundError, NotADirectoryError):
        return None


def _version(found):
    return f"{found.st_ino}:{found.st_mtime_ns}:{found.st_size}"  # every write makes a new file, so a new number
