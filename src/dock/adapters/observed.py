"""A kind that times, counts and traces what is asked of the one it holds."""

import time
from pathlib import Path

from .. import telemetry
from ..ports.kind import Absent


class Observed:
    def __init__(self, kind):
        self._kind, self.ahead = kind, kind.ahead

    def __repr__(self):
        return repr(self._kind)

    def write(self, key, source):
        size = len(source) if isinstance(source, bytes) else Path(source).stat().st_size
        with telemetry.call("write"):
            self._kind.write(key, source)
        telemetry.moved("write", size)

    def read(self, key, start=0, length=None):
        with telemetry.call("read", ordinary=Absent):
            found = self._kind.read(key, start, length)
        telemetry.moved("read", len(found[0]))
        return found

    def look(self, key):
        with telemetry.call("look", ordinary=Absent):
            return self._kind.look(key)

    def list(self, prefix):
        with telemetry.call("list"):
            return self._kind.list(prefix)

    def walk(self, prefix, after=""):
        """Timed without what its caller does between two files."""
        seconds, failure, found = 0.0, None, self._kind.walk(prefix, after)
        try:
            while True:
                began = time.perf_counter()
                try:
                    one = next(found, None)
                except Exception as error:
                    failure = telemetry.error_type(error)
                    raise
                finally:
                    seconds += time.perf_counter() - began
                if one is None:
                    return
                yield one
        finally:
            telemetry.called("walk", seconds, failure)

    def delete(self, key):
        with telemetry.call("delete"):
            self._kind.delete(key)

    def ready(self):
        self._kind.ready()  # asked before each request of a folder: only its failure is worth telling, and is told

    def recover(self):
        with telemetry.call("recover"):
            self._kind.recover()
