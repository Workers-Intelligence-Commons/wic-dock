"""The parts of files this process sends to a bucket or fetches from it, several
at once, as dock.sizing's rule allows for all of them together.

What readers hold is bounded however many they are and however slowly they
read: each has one piece of PIECE bytes, and at most one small part beyond what
the rule allows."""

import collections
import contextlib
import functools
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait

from .sizing import POLL, SETTLE, SHARE, Sizing

# parts sent at once by every upload of this process together: R2 gives each connection a few MiB/s, so a link fills
# only with many connections at once
UPLOADS = 32
PIECE = 1 << 20  # bytes a reader gets at once: what a reader that stops costs
SMALLEST = 1 << 20  # bytes of a new reader's first part, and of one that starts though others hold the memory
LARGEST = 64 << 20  # bytes of the parts of a reader that goes through a file: each request waits, whatever its size
AWAY = 10.0  # seconds a reader is busy with a piece before what waits for it may go
DOWNLOADS = max(1, int((os.cpu_count() or 1) * SHARE))  # parts fetched, and decompressed, at once in all


class _NotStarted(Exception):
    """A part that never started because another part of its upload failed."""


class _Moment:
    """A part in flight: the monotonic time it started, and whether it may be
    large, which it may not when it started only because its reader had none."""

    __slots__ = ("at", "fits")

    def __init__(self, at, fits):
        self.at, self.fits = at, fits


class _Part:
    """A part fetched for a reader. future and moment are None once it was
    dropped or taken."""

    __slots__ = ("fetch", "moment", "stop", "future")

    def __init__(self, fetch, moment, stop=None):
        self.fetch, self.moment, self.stop, self.future = fetch, moment, stop, None

    def piece(self, at) -> bytes | None:
        """A copy of the part's bytes from at, so the part itself can go; None
        once it was dropped."""
        future = self.future
        return None if future is None else bytes(memoryview(future.result())[at:at + PIECE])


class _Reader:
    """The parts that wait for a reader, and since when it is busy with the
    last piece it got (None: it is not)."""

    def __init__(self):
        self.held, self.away = collections.deque(), None


class Transfers:
    def __init__(self, limit, settle=SETTLE):
        self.sizing, self.settle = Sizing(limit), settle
        self.executor = ThreadPoolExecutor(limit, thread_name_prefix="transfer")
        self.changed = threading.Condition()  # its lock can be taken again by the thread that holds it
        self.started = []  # the _Moment of each part in flight
        self.readers = set()

    def run(self, send, numbers) -> list:
        """send(number) for each of numbers, results in their order. The
        first failure is raised once every part already started has ended;
        the parts not started by then never start."""
        failed = threading.Event()
        futures = [self.executor.submit(self._one, send, number, failed) for number in numbers]
        try:
            return [future.result() for future in futures]
        except BaseException as error:
            self._stop(failed)
            for future in futures:
                future.cancel()
            wait(futures)
            if isinstance(error, _NotStarted):  # a part waiting before the failing one: raise the failure itself
                errors = (future.exception() for future in futures if not future.cancelled())
                raise next(found for found in errors if found is not None and not isinstance(found, _NotStarted))
            raise

    def in_order(self, fetch, parts):
        """fetch(part) for each of parts, results in their order, fetched
        ahead of the reader. A part is in flight until the reader took it, so
        what a slow reader leaves waiting counts. A reader's next part always
        starts, whatever else runs, so no reader waits for another: parts are
        small."""
        reader, parts, more = _Reader(), iter(parts), True
        with self._reading(reader):
            while True:
                while more and (moment := self._start(always=not reader.held)) is not None:
                    try:
                        part = next(parts)
                    except StopIteration:
                        more = False
                        self._end(moment)
                        break
                    self._add(reader, _Part(functools.partial(fetch, part), moment))
                if not reader.held:
                    return
                first = reader.held[0]
                if first.future is None:  # dropped while the reader was away
                    self._again(first)
                data = first.future.result()
                self._taken(reader)
                yield from self._away(reader, data)
                del data

    def stream(self, fetch, cut, start, end):
        """The bytes from start to end, in pieces of at most PIECE bytes, from
        parts fetched ahead of the reader. fetch(at, stop) gives those from at
        to stop, and cut(at, size) where a part of about size bytes from at
        ends. Parts are small for a new reader, and larger as it takes them. A
        reader that stays away while others need memory loses what waits for
        it, which is fetched again, in small parts, once it is back."""
        reader, at, size = _Reader(), start, SMALLEST
        with self._reading(reader):
            while at < end:
                ahead = reader.held[-1].stop if reader.held else at
                while ahead < end and (moment := self._start(always=not reader.held)) is not None:
                    allowed = size if moment.fits else SMALLEST
                    stop = min(cut(ahead, allowed), end)
                    self._add(reader, _Part(functools.partial(fetch, ahead, stop), moment, stop))
                    ahead = stop
                first = reader.held[0]
                first.future.result()
                begins = at
                while at < first.stop and (piece := first.piece(at - begins)) is not None:
                    at += len(piece)
                    if at == first.stop:
                        self._taken(reader)
                        size = min(2 * size, LARGEST)
                    yield from self._away(reader, piece)
                    del piece
                if at < first.stop or any(part.future is None for part in reader.held):
                    self._forget(reader)  # some of what waited was dropped: from here again
                    size = SMALLEST

    @contextlib.contextmanager
    def _reading(self, reader):
        with self.changed:
            self.readers.add(reader)
        try:
            yield
        finally:
            self._forget(reader)
            with self.changed:
                self.readers.discard(reader)

    def _away(self, reader, piece):
        """Give the reader a piece, and know since when it is busy with it."""
        reader.away = time.monotonic()
        try:
            yield piece
        finally:
            with self.changed:  # not while what waits for it is dropped
                reader.away = None

    def _add(self, reader, part):
        with self.changed:
            reader.held.append(part)
        part.future = self.executor.submit(part.fetch)

    def _taken(self, reader):
        with self.changed:
            self._drop(reader.held.popleft())

    def _again(self, part):
        with self.changed:
            part.moment = self._count(time.monotonic(), fits=False)
        part.future = self.executor.submit(part.fetch)

    def _forget(self, reader):
        with self.changed:
            while reader.held:
                self._drop(reader.held.pop())

    def _drop(self, part):
        """A part no longer in flight. One being fetched counts until it is.
        Call it with the lock held."""
        future, moment, part.future, part.moment = part.future, part.moment, None, None
        if moment is None:
            return
        if future is None or future.cancel() or future.done():
            self._end(moment)
        else:
            future.add_done_callback(lambda _: self._end(moment))

    def _drop_what_waits(self, now):
        """Drop what waits for the readers away for long. Call it with the
        lock held."""
        for reader in self.readers:
            if reader.away is not None and now - reader.away >= AWAY:
                for part in reader.held:
                    self._drop(part)

    def _start(self, always=False):
        """What counts a part that starts now, None when none may."""
        with self.changed:
            now = time.monotonic()
            fits = self._fits(now)
            if not fits:
                self._drop_what_waits(now)
                fits = self._fits(now)
            return self._count(now, fits) if fits or always else None

    def _fits(self, now) -> bool:
        unseen = sum(now - moment.at < self.settle for moment in self.started)
        return self.sizing.may_start(len(self.started), unseen)

    def _count(self, now, fits):
        moment = _Moment(now, fits)
        self.started.append(moment)
        return moment

    def _end(self, moment):
        with self.changed:
            self.started.remove(moment)
            self.changed.notify_all()

    def _stop(self, failed):
        with self.changed:
            failed.set()
            self.changed.notify_all()

    def _one(self, send, number, failed):
        with self.changed:
            while True:
                if failed.is_set():
                    raise _NotStarted()
                if (moment := self._start()) is not None:
                    break
                self.changed.wait(POLL)  # a part's end wakes it sooner
        try:
            return send(number)
        except BaseException:
            self._stop(failed)
            raise
        finally:
            self._end(moment)


_made, _making = {}, threading.Lock()


def _shared(name, limit) -> Transfers:
    with _making:
        if name not in _made:
            _made[name] = Transfers(limit)
        return _made[name]


def uploads() -> Transfers:
    """The parts this process sends."""
    return _shared("uploads", UPLOADS)


def downloads() -> Transfers:
    """The parts this process fetches."""
    return _shared("downloads", DOWNLOADS)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_made.clear)  # a forked process has none of the threads
