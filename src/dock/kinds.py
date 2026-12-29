"""Dock kinds: where a dock keeps its files, a local folder (Folder) or
an S3-compatible bucket (Bucket). A file is named by a key, '/'-separated
parts such as models/<name>/config.json, and a kind supplies these
operations on them, nothing else; compression, the records and the runs are
built above them, alike for every kind:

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

import contextlib
import errno
import hashlib
import heapq
import http.client
import json
import logging
import os
import shutil
import stat
import tempfile
import threading
import time
from pathlib import Path

from .errors import NoDockFolder
from .files import sync_file, sync_folder
from .transfers import uploads

PART = 64 << 20  # bytes per part of an S3 upload: a file larger than this goes up in parts, several at once
PARTS = 10_000  # parts S3 takes for one file, so those of a very large file are larger
LONGEST = 1024  # bytes of the longest name S3 takes
TRIES = 5  # times one read of an object's bytes is asked for in all, when its answer is cut while it is read
WAIT = 1  # seconds waited after the first cut answer of a read; doubled after each one that follows
INSIDE = ".self"  # in a folder that has the name of a file, that file; no key can end with it
BESIDE = ".beside"  # the folder of the files whose key goes on after another file's

log = logging.getLogger("dock")


class Absent(Exception):
    """No file under that key."""


class Changed(Exception):
    """The file is no longer at the version it was found at."""


class Folder:
    """A dock's files under one local folder, each key a path below it. No
    file is ever moved to make room for another. So the file of a key that is
    a folder already is in that folder, as INSIDE, and the file of a key below
    another file is under BESIDE, where every file is an INSIDE.

    A linked folder is read when a key names it, and no list goes into it."""

    ahead = False  # whether a read waits so long that several are worth keeping in flight (dock.ahead)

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


class Bucket:
    """A dock's files as keys under s3://bucket/prefix, where other programs
    may have theirs. A file larger than part goes up in parts of that size,
    sent with those of every other upload of this process (dock.transfers)."""

    ahead = True

    def __init__(self, client, bucket, prefix, part=PART, sending=None, asking=None, notes=None):
        """notes: a folder of this machine's own, where the uploads in parts
        under way are written down, so the next service knows which are its
        own."""
        self.client, self.bucket, self.prefix, self.part = client, bucket, prefix.strip("/"), part
        self.sending = sending  # the Transfers its files go through; None: those of the whole process
        self.asking = asking or client  # what asks whether the bucket is there
        self.notes = notes and Path(notes)
        self._left = []  # the uploads in parts that could not be given up

    def __repr__(self):
        return f"Bucket(s3://{self.bucket}/{self.prefix})"

    def key(self, key):
        """The bucket's own key for a dock key."""
        return f"{self.prefix}/{key}" if self.prefix else key

    def _fits(self, key) -> bool:
        return len(self.key(key).encode()) <= LONGEST

    def write(self, key, source):
        if not self._fits(key):
            raise OSError(errno.ENAMETOOLONG, os.strerror(errno.ENAMETOOLONG), key)
        self._give_up_those_left()
        sending = self.sending or uploads()
        if isinstance(source, bytes):
            self.client.put_object(Bucket=self.bucket, Key=self.key(key), Body=source)
            return
        size = os.path.getsize(source)
        if size <= self.part:
            def send(_):
                with open(source, "rb") as file:
                    self.client.put_object(Bucket=self.bucket, Key=self.key(key), Body=file)
            sending.run(send, [1])
        else:
            self._write_parts(key, source, size, sending)
        Path(source).unlink()

    def _write_parts(self, key, source, size, sending):
        part = max(self.part, -(-size // PARTS))
        upload = {"Bucket": self.bucket, "Key": self.key(key)}
        upload["UploadId"] = self.client.create_multipart_upload(**upload)["UploadId"]

        def send(number):
            with open(source, "rb") as file:
                file.seek((number - 1) * part)
                body = file.read(part)
            return {"PartNumber": number, "ETag": self.client.upload_part(**upload, PartNumber=number, Body=body)["ETag"]}

        try:
            self._write_down(upload)
            parts = sending.run(send, range(1, -(-size // part) + 1))
            self._complete(key, upload, parts)
        except BaseException:
            self._give_up(upload)
            raise
        self._forget(upload)

    def _note(self, upload) -> Path:
        return self.notes / hashlib.sha256(upload["UploadId"].encode()).hexdigest()

    def _write_down(self, upload):
        if self.notes is not None:
            self.notes.mkdir(parents=True, exist_ok=True)
            self._note(upload).write_text(json.dumps(upload), encoding="utf-8")
            sync_file(self._note(upload))

    def _forget(self, upload):
        if self.notes is not None:
            self._note(upload).unlink(missing_ok=True)

    def _complete(self, key, upload, parts):
        from botocore.exceptions import ClientError

        try:
            self.client.complete_multipart_upload(**upload, MultipartUpload={"Parts": parts})
        except ClientError as error:
            # asked again after an answer that never came, S3 no longer knows an upload it completed
            if _code(error) != "NoSuchUpload" or not self._is_made_of(key, parts):
                raise

    def _is_made_of(self, key, parts) -> bool:
        """Whether the file under key is those parts: S3 makes its ETag of theirs."""
        try:
            digests = b"".join(bytes.fromhex(part["ETag"].strip('"')) for part in parts)
            return self.look(key)[1].strip('"') == f"{hashlib.md5(digests).hexdigest()}-{len(parts)}"
        except (Absent, ValueError):
            return False

    def _give_up(self, upload):
        """Have S3 remove the parts it holds of an upload; later, when it does
        not answer now."""
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            self.client.abort_multipart_upload(**upload)
        except (BotoCoreError, ClientError, OSError) as error:
            if not isinstance(error, ClientError) or _code(error) != "NoSuchUpload":
                log.warning("the parts of %s stay in the bucket for now: %s", upload["Key"], error)
                self._left.append(upload)
                return
        self._forget(upload)

    def _give_up_those_left(self):
        left, self._left = self._left, []
        for upload in left:
            self._give_up(upload)

    def recover(self):
        """The parts of an upload stay in a bucket, paid for and shown by no
        listing of files, until it is completed or given up. Those of another
        program look the same, so only the uploads written down are given up."""
        for note in sorted(self.notes.glob("*")) if self.notes is not None else ():
            try:
                upload = json.loads(note.read_text(encoding="utf-8"))
                upload = {name: upload[name] for name in ("Bucket", "Key", "UploadId")}
            except (ValueError, KeyError, TypeError):
                note.unlink()  # cut while it was written: before any part was sent
                continue
            log.info("removing the parts of %s, whose upload was cut", upload["Key"])
            self._give_up(upload)

    def _get(self, key, span):
        """The bytes and ETag of the answer to a get of key. An answer cut
        while its body is read (a broken or timed out connection) is asked
        for again, the same request, TRIES times in all with a wait that
        doubles from WAIT; the last cut raises as it is. An answer that is
        an error is raised at once."""
        from botocore.exceptions import (ConnectionClosedError, IncompleteReadError, ReadTimeoutError,
                                         ResponseStreamingError)
        from urllib3.exceptions import ProtocolError

        cut = (ResponseStreamingError, ReadTimeoutError, ConnectionClosedError, IncompleteReadError, ProtocolError,
               http.client.IncompleteRead, ConnectionError, TimeoutError)
        for attempt in range(TRIES):
            answer = self.client.get_object(Bucket=self.bucket, Key=self.key(key), **span)
            try:
                return answer["Body"].read(), answer["ETag"]
            except cut:
                if attempt == TRIES - 1:
                    raise
            time.sleep(WAIT * 2 ** attempt)

    def read(self, key, start=0, length=None):
        from botocore.exceptions import ClientError

        if length == 0:
            return b"", self.look(key)[1]
        if not self._fits(key):
            raise Absent(key)
        if start < 0:
            span = {"Range": f"bytes={start}"}  # the last -start bytes
        elif length is None:
            span = {"Range": f"bytes={start}-"} if start else {}
        else:
            span = {"Range": f"bytes={start}-{start + length - 1}"}
        try:
            data, etag = self._get(key, span)
        except ClientError as error:
            if _code(error) in ("404", "NoSuchKey", "NotFound"):
                raise Absent(key) from None
            if _code(error) in ("416", "InvalidRange"):  # start past the end
                return b"", self.look(key)[1]
            raise
        return (data if length is None else data[:length]), etag

    def look(self, key):
        from botocore.exceptions import ClientError

        if not self._fits(key):
            raise Absent(key)
        try:
            answer = self.client.head_object(Bucket=self.bucket, Key=self.key(key))
        except ClientError as error:
            if _code(error) in ("404", "NoSuchKey", "NotFound"):
                raise Absent(key) from None
            raise
        return answer["ContentLength"], answer["ETag"]

    def list(self, prefix):
        found, start = {}, len(self.key(""))
        for page in self._pages(prefix, Delimiter="/"):
            for item in page.get("Contents", []):
                found[item["Key"][start:]] = item["Size"]
            for item in page.get("CommonPrefixes", []):
                found[item["Prefix"][start:]] = None
        return found

    def walk(self, prefix, after=""):
        start = len(self.key(""))
        for page in self._pages(prefix, **({"StartAfter": self.key(after)[:LONGEST]} if after else {})):
            for item in page.get("Contents", []):
                if (key := item["Key"][start:]) > after:
                    yield key, item["Size"]

    def _pages(self, prefix, **how):
        if not self._fits(prefix):
            return ()
        return self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=self.key(prefix), **how)

    def delete(self, key):
        if self._fits(key):
            self.client.delete_object(Bucket=self.bucket, Key=self.key(key))  # S3 answers the same when absent

    def ready(self):
        self.asking.list_objects_v2(Bucket=self.bucket, Prefix=self.key(""), MaxKeys=1)


def _code(error) -> str:
    return error.response["Error"]["Code"]
