"""Which service a bucket is for. Two services on one store would each add to
the logs of runs without knowing what the other added. The lock of a file keeps
a second one off on one machine; for a bucket, which any machine reaches, the
service also writes a file of the bucket again every EVERY seconds. One that
starts and finds that file written by another watches it for UNTIL seconds: it
goes on only when nobody wrote it meanwhile.

Each write is conditional on the file being as this service left it, which S3
checks. A service that finds another's there, or that could not write its own
for UNTIL seconds, writes nothing more."""

import logging
import secrets
import threading
import time
from pathlib import Path

from .. import telemetry
from ..domain.errors import DockSettingError

NAME = ".dock-service"  # says no key
EVERY, UNTIL = 20.0, 60.0

log = logging.getLogger("dock")


class _Taken(Exception):
    """The file is no longer as this service left it."""


def _now() -> float:
    """Seconds that also go by while the machine sleeps."""
    return time.clock_gettime(time.CLOCK_BOOTTIME) if hasattr(time, "CLOCK_BOOTTIME") else time.monotonic()


class Claim:
    def __init__(self, bucket, folder, lost, every=EVERY, until=UNTIL):
        """bucket: a dock.adapters.bucket.Bucket. folder: one of this machine's own,
        locked by this service, where it notes its name, so the one that
        starts after it does not wait. lost: called once when another service
        has the store."""
        self.client, self.where = bucket.client, {"Bucket": bucket.bucket, "Key": bucket.key(NAME)}
        self.note, self.lost, self.every, self.until = Path(folder) / "service", lost, every, until
        self.me, self.count, self.version = secrets.token_hex(8), 0, None
        self.renewed = None  # when the last write that succeeded began; None when the bucket takes no claim
        self._stop, self._thread = threading.Event(), None

    def take(self):
        from botocore.exceptions import ClientError

        before = self.note.read_text(encoding="ascii") if self.note.exists() else None
        try:
            found = self._look()
            if found is not None and found[0] != before:
                log.info("the bucket was in use by another dock service: making sure for %d s that it stopped",
                         self.until)
                time.sleep(self.until)
                again = self._look()
                if again is not None and again != found:
                    raise _Taken()
                found = again
            self.version = found and found[1]
            self._write()
        except _Taken:
            raise DockSettingError("another dock service already runs on this store") from None
        except ClientError as error:
            log.warning("the bucket does not let this service say that it uses it (%s): make sure that no other one "
                        "does", error)
            telemetry.event("bucket takes no claim", level=logging.WARNING, error=error)
            self.renewed = None
            return
        self.note.write_text(self.me, encoding="ascii")
        self._thread = threading.Thread(target=self._keep, name="claim", daemon=True)
        self._thread.start()

    def held(self) -> bool:
        return self.renewed is None or _now() - self.renewed < self.until

    def leave(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None
            if self.held():
                try:
                    self.client.delete_object(**self.where)
                except Exception as error:  # the next service waits a while, no more
                    log.warning("the bucket still says that this service uses it: %s", error)

    def _keep(self):
        while not self._stop.wait(self.every):
            try:
                self._write()
            except _Taken:
                self.renewed = _now() - self.until
                log.critical("another dock service has this store: this one stops")
                telemetry.event("another dock has the store", level=logging.ERROR)
                self.lost()
                return
            except Exception as error:
                log.warning("the bucket was not told that this service still uses it: %s", error)
                telemetry.event("claim on the bucket not renewed", level=logging.WARNING, error=error)

    def _look(self) -> tuple[str, str] | None:
        """(the name of the service that wrote the file, its version)."""
        from botocore.exceptions import ClientError

        try:
            answer = self.client.get_object(**self.where)
        except ClientError as error:
            if error.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return None
            raise
        return answer["Body"].read(200).decode("ascii", "replace").partition(" ")[0], answer["ETag"]

    def _write(self):
        from botocore.exceptions import ClientError

        for _ in range(3):
            began, self.count = _now(), self.count + 1
            guard = {"IfNoneMatch": "*"} if self.version is None else {"IfMatch": self.version}
            try:
                self.version = self.client.put_object(**self.where, Body=f"{self.me} {self.count}\n".encode(),
                                                      **guard)["ETag"]
                self.renewed = began
                return
            except ClientError as error:
                # 409: another conditional write was under way. NoSuchKey: the file was removed
                if error.response["Error"]["Code"] not in ("PreconditionFailed", "412", "ConditionalRequestConflict",
                                                           "409", "NoSuchKey", "404"):
                    raise
            found = self._look()
            if found is not None and found[0] != self.me:
                raise _Taken()
            self.version = found and found[1]  # written, but its answer never came; or removed
        raise _Taken()
