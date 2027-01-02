"""The dock's service as a program: one process that listens for the signals
that stop it, and one it starts, which holds the store and answers."""

import contextlib
import ipaddress
import logging
import os
import signal
import socket
import threading

from granian import Granian
from granian.constants import HTTPModes, Interfaces
from granian.http import HTTP1Settings

from ..runtime import known_callers, limits

LISTENS = "DOCK_LISTENS"  # how the first process tells the second where it listens
HEADERS_MAX = 64 << 10  # bytes of a request's first line and headers
HEADERS_TIME = 60  # seconds they have to come in, and an idle connection stays
LAST = 30  # seconds the requests under way have to end once the service is asked to stop
CLOSING = 10  # seconds the process that answers then has to give up what is left and leave the store
ENOUGH = getattr(signal, "SIGUSR1", None)  # tells that process that LAST went by; Windows has no such signal


def how(requests_max, headers_time=HEADERS_TIME) -> dict:
    """What the server is given for so many requests at once. It lets in more than those, which the dock itself tells
    that it is busy."""
    return {"interface": Interfaces.ASGI, "http": HTTPModes.http1, "websockets": False, "log_enabled": False,
            "backlog": 2048, "backpressure": 2 * requests_max,
            "http1_settings": HTTP1Settings(header_read_timeout=int(headers_time * 1000), max_buffer_size=HEADERS_MAX)}


def serve(host, port) -> int:
    """Answer until the program is asked to stop: 0; 1 when what answers ended by itself."""
    known_callers()  # bad settings are refused here, before anything starts
    _, requests_max, _ = limits()
    for asked in (signal.SIGTERM, signal.SIGINT):  # SIGINT is ignored in what a shell starts in the background
        signal.signal(asked, signal.default_int_handler)
    with _taken(host, port) as port:
        os.environ[LISTENS] = f"{host} {port}"
        server = Granian("dock.controllers.answering:app", address=host, port=port, factory=True,
                         workers_kill_timeout=LAST + CLOSING, **how(requests_max))
        server.on_startup(lambda: _end_what_lasts(server))
        try:
            server.serve()
        except KeyboardInterrupt:  # before it listened for the signals itself
            pass
        except SystemExit as ended:
            return int(ended.code or 0)
    if server.interrupt_children:
        return 1
    logging.info("the dock stopped, as asked")
    return 0


def _end_what_lasts(server):
    """Once asked to stop, the server waits for the requests under way for as long as they take: say when to give up."""
    def asked(number, frame):
        later = threading.Timer(LAST, lambda: [os.kill(one.inner.pid, ENOUGH) for one in server.wrks if one.is_alive()])
        later.daemon = True
        later.start()
        stop(number, frame)
    stop = signal.getsignal(signal.SIGTERM)
    if ENOUGH is not None:
        for one in (signal.SIGTERM, signal.SIGINT):
            signal.signal(one, asked)


@contextlib.contextmanager
def _taken(host, port):
    """The port, known to be free and kept for the server. The server shares it with any other program of this user
    that asks for it, so two docks would each get a part of the requests."""
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    with socket.socket(family) as alone:
        alone.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        alone.bind((host, port))
        port = alone.getsockname()[1]
    with socket.socket(family) as kept:
        if hasattr(socket, "SO_REUSEPORT"):
            kept.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            kept.bind((host, port))
        yield port


def is_this_machine(host) -> bool:
    """Whether only this machine is reached under that name or address."""
    with contextlib.suppress(ValueError):
        return ipaddress.ip_address(host).is_loopback
    return host == "localhost" or host.endswith(".localhost")
