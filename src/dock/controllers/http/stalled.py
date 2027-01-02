"""What keeps callers from holding connections they do nothing with: one that stopped sending or reading is cut, and so
are those that ask nothing once there are too many. A slow caller that goes on sending or reading is never cut."""

import asyncio
import collections
import contextlib
import fcntl
import os
import socket
import struct
import time

from anyio.to_thread import run_sync

from ... import telemetry

ACKNOWLEDGED = 120  # where Linux's tcp_info says how many bytes the other side has taken
EVERY = 1  # seconds between two looks at the connections, at most
SIOCOUTQ = 0x5411  # asks Linux how many bytes sent the other side has not taken yet


class Stalled:
    """Cuts the connections of one server whose caller stopped for `seconds`, and past `most` connections those with no
    request under way.

    The server holds what a caller did not read yet, and so does the system: only the system knows whether the caller
    still takes some of it."""

    def __init__(self, seconds, most):
        self.seconds, self.most = seconds, most
        self._asking = collections.Counter()  # {a caller's address: its requests under way}
        self._ports = set()  # those of this server, known from its requests
        self._seen = {}  # {a caller's address: (bytes it had taken, when that last changed)}

    @contextlib.asynccontextmanager
    async def watching(self):
        task = asyncio.ensure_future(self._watch())
        try:
            yield
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def ended(self):
        """Wait for the requests under way. The server says that it stops once their connections are closed, while they
        may still use the store."""
        while self._asking:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.01)  # and for what ends with their tasks, such as the threads they used

    def middleware(self, app):
        async def watched(scope, receive, send):
            if scope["type"] != "http":
                await app(scope, receive, send)
                return
            self._ports.add(int(scope["server"][1]))
            caller = scope["client"][0], int(scope["client"][1])
            coming = any(name == b"transfer-encoding" or (name == b"content-length" and value != b"0")
                         for name, value in scope["headers"])
            answering = False

            async def received():
                nonlocal coming
                asked = asyncio.ensure_future(receive())
                try:
                    while coming and not answering:
                        if (await asyncio.wait([asked], timeout=self.seconds))[0]:
                            break
                        if not answering:
                            self._cut_caller(caller)
                            telemetry.cut("stopped sending")
                            return {"type": "http.disconnect"}
                    message = await asked
                finally:
                    asked.cancel()
                coming = message.get("more_body", False)
                return message

            async def sent(message):
                nonlocal answering
                answering = True
                await send(message)
            self._asking[caller] += 1
            try:
                await app(scope, received, sent)
            finally:
                self._asking[caller] -= 1
                if not self._asking[caller]:
                    del self._asking[caller]
        return watched

    async def _watch(self):
        while True:
            await asyncio.sleep(min(EVERY, self.seconds / 4))
            await run_sync(self._look, set(self._asking))

    def _look(self, asking):
        now, seen, count = time.monotonic(), {}, 0
        for who, link in _connections(self._ports):
            count += 1
            waiting = _asked(link, SIOCOUTQ)
            if not waiting:
                if count > self.most and who not in asking:
                    _cut(link)
                    telemetry.cut("asked nothing")
                continue
            taken = _taken(link, waiting)
            before = self._seen.get(who)
            seen[who] = before if before and before[0] == taken else (taken, now)
            if now - seen[who][1] >= self.seconds:
                _cut(link)
                telemetry.cut("stopped reading")
        self._seen = seen

    def cut_all(self):
        for _, link in _connections(self._ports):
            _cut(link)
            telemetry.cut("outlasted the stop")

    def _cut_caller(self, caller):
        for who, link in _connections(self._ports):
            if who == caller:
                _cut(link)


def _connections(ports):
    """(the caller's address, the connection) for each one this process holds to the ports it serves, to be used at
    once."""
    for name in os.listdir("/proc/self/fd") if os.path.isdir("/proc/self/fd") else ():
        try:
            copy = os.dup(int(name))
        except OSError:  # closed meanwhile
            continue
        try:
            link = socket.socket(fileno=copy)
        except OSError:  # no socket
            os.close(copy)
            continue
        with link:
            try:
                if link.family not in (socket.AF_INET, socket.AF_INET6) or link.getsockname()[1] not in ports:
                    continue
                who = link.getpeername()[:2]
            except OSError:  # one that listens, or whose caller left
                continue
            yield who, link


def _asked(link, what) -> int:
    return struct.unpack("i", fcntl.ioctl(link.fileno(), what, b"\0" * 4))[0]


def _taken(link, waiting) -> int:
    """A number that changes when the caller took more of its answer."""
    told = link.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 256)
    return struct.unpack_from("=Q", told, ACKNOWLEDGED)[0] if len(told) >= ACKNOWLEDGED + 8 else -waiting


def _cut(link):
    with contextlib.suppress(OSError):  # its caller left meanwhile
        link.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))  # what it did not take goes too
        link.shutdown(socket.SHUT_RDWR)
