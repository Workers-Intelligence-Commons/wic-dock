"""One connection to the service, as uvicorn reads it, with what keeps a caller
that sends without end, or that neither sends nor reads, from costing the
service more than a little for a little while. A slow caller that goes on
sending or reading is never cut."""

import logging
import socket
import struct
import time

from uvicorn.protocols.http.httptools_impl import HttpToolsProtocol

from dock.errors import DockError, HeadersTooLarge, Invalid
from dock.service import problem_body

HEADERS_MAX = 64 << 10  # bytes of what comes with a body or without one: its first line, its headers, its trailers
HEADERS_TIME = 60  # seconds they have to come in, and an idle connection stays
STALLED = 300  # seconds a caller may go without sending a byte of its body or reading one of its answer
LEFTOVER = 1 << 30, 60  # bytes and seconds a body may still come in once its request was answered
ACKNOWLEDGED = 120  # where Linux's tcp_info says how many bytes the other side has taken

TOO_LARGE = HeadersTooLarge(f"a request's first line and headers take at most {HEADERS_MAX} bytes")

log = logging.getLogger("dock")


def connection(connections_max, stalled=STALLED, headers_time=HEADERS_TIME):
    """The protocol of the connections of one service, connections_max of them
    at most."""
    return type("Connection", (_Connection,),
                {"connections_max": connections_max, "stalled": stalled, "headers_time": headers_time})


class _Connection(HttpToolsProtocol):
    def connection_made(self, transport):
        super().connection_made(transport)
        # else the system holds back the end of a short answer until its caller acknowledged the start, some 40 ms
        transport.get_extra_info("socket").setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.around = 0  # bytes come since the last one of a body
        self.moved = self.began = time.monotonic()  # when this caller last sent or took a byte; when it began this
        self.taken, self.leftover = 0, 0
        self.watching = None
        if len(self.connections) > self.connections_max:
            transport.abort()
            return
        self._watch()

    def connection_lost(self, exc):
        if self.watching is not None:
            self.watching.cancel()
        super().connection_lost(exc)

    # What it sends

    def data_received(self, data):
        self.moved = time.monotonic()
        self.around += len(data)
        if self._answered_early():
            self.leftover += len(data)
            if self.leftover > LEFTOVER[0]:
                self.transport.abort()
                return
        super().data_received(data)
        if self.around > HEADERS_MAX and not self.transport.is_closing():
            self._refuse(TOO_LARGE)

    def on_message_begin(self):
        super().on_message_begin()
        self.reading, self.began, self.leftover, self.head = True, time.monotonic(), 0, 0

    def on_chunk_header(self):
        self.around = 0

    def on_body(self, body):
        self.around = 0
        super().on_body(body)

    def on_url(self, url):
        self._count(url)
        super().on_url(url)

    def on_header(self, name, value):
        self._count(name + value)
        if self.reading:  # what follows a body is no header of its request
            super().on_header(name, value)

    def on_headers_complete(self):
        if self.parser.get_http_version() not in ("1.0", "1.1"):  # one that names no version is of HTTP/0.9
            self.refusal = Invalid("the dock speaks HTTP/1.1")
            raise self.refusal
        self.reading, self.around = False, 0
        super().on_headers_complete()

    def on_message_complete(self):
        self.around = 0
        self.began = time.monotonic()
        super().on_message_complete()

    refusal, head = None, 0  # why it is refused, if it is; bytes of the first line and headers read so far
    reading = False  # whether a request's first line and headers are coming in

    def _count(self, data):
        """What came whole at once is known here only."""
        self.head += len(data)
        if self.head > HEADERS_MAX:
            self.refusal = TOO_LARGE
            raise self.refusal  # the parser stops, and send_400_response answers

    def send_400_response(self, msg):
        self._refuse(self.refusal or Invalid("the bytes received are not an HTTP request"))

    def _refuse(self, error: DockError):
        if self.cycle is not None and self.cycle.response_started and not self.cycle.response_complete:
            self.transport.abort()  # in the middle of another answer
            return
        body = problem_body(error)
        self.transport.write(
            f"HTTP/1.1 {error.status} \r\nContent-Type: application/problem+json\r\nContent-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n".encode() + body)
        self.transport.close()

    # What it does not do

    def _answered_early(self) -> bool:
        """Whether the body of a request already answered is still coming."""
        return self.cycle is not None and self.cycle.response_complete and self.cycle.more_body

    def _watch(self):
        self.watching = self.loop.call_later(min(self.stalled, self.headers_time) / 4, self._watch)
        now = time.monotonic()
        if self._is_sending():
            if (taken := self._taken_by_caller()) != self.taken:
                self.taken, self.moved = taken, now
            late = now - self.moved > self.stalled
        elif self.reading:
            late = now - self.began > self.headers_time
        elif self._answered_early():
            late = now - self.began > LEFTOVER[1]
        elif self.cycle is None or self.cycle.response_complete:  # between two requests
            late = now - self.moved > self.headers_time
        elif self.cycle.more_body and not self.flow.read_paused:
            late = now - self.moved > self.stalled
        else:  # the service is at work
            self.moved = now
            return
        if late:
            log.info("cut a connection whose caller stopped sending or reading")
            self.transport.abort()

    def _is_sending(self) -> bool:
        return self.transport.get_write_buffer_size() > 0

    def _taken_by_caller(self) -> int:
        """A number that changes when the caller took more of its answer. What
        waits in the service's own memory says it late: the system holds
        megabytes after it."""
        link = self.transport.get_extra_info("socket")
        try:
            return struct.unpack_from("=Q", link.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 256), ACKNOWLEDGED)[0]
        except (AttributeError, OSError, struct.error):  # only Linux says it so
            return -self.transport.get_write_buffer_size()
