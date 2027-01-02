"""The kind of dock that keeps its files in an S3-compatible bucket (dock.ports.kind)."""

import errno
import hashlib
import http.client
import json
import logging
import os
import time
from pathlib import Path

from .. import telemetry
from ..files import sync_file
from ..ports.kind import Absent
from ..transfers import uploads

PART = 64 << 20  # bytes per part of an S3 upload: a file larger than this goes up in parts, several at once
PARTS = 10_000  # parts S3 takes for one file, so those of a very large file are larger
LONGEST = 1024  # bytes of the longest name S3 takes
TRIES = 5  # times one read of an object's bytes is asked for in all, when its answer is cut while it is read
WAIT = 1  # seconds waited after the first cut answer of a read; doubled after each one that follows

log = logging.getLogger("dock")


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
                telemetry.event("parts of an upload left in the bucket", level=logging.WARNING, error=error)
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
            telemetry.event("parts of a cut upload removed")
            self._give_up(upload)

    def _get(self, key, span):
        """The bytes and ETag of the answer to a get of key. An answer cut
        while its body is read (a broken or timed out connection) is asked
        for again, the same request, TRIES times in all with a wait that
        doubles from WAIT; the last cut raises as it is. An answer that is
        an error is raised at once."""
        from botocore.exceptions import (
            ConnectionClosedError,
            IncompleteReadError,
            ReadTimeoutError,
            ResponseStreamingError,
        )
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
