"""The dock's service as a program: one process that listens for the signals
that stop it, and one it starts, which holds the store and answers."""

import contextlib
import ipaddress
import logging
import os
import signal
import socket

from granian import Granian
from granian.constants import HTTPModes, Interfaces
from granian.http import HTTP1Settings

from ..runtime import known_callers, limits

LISTENS = "DOCK_LISTENS"  # how the first process tells the second where it listens
HEADERS_MAX = 64 << 10  # bytes of a request's first line and headers
HEADERS_TIME = 60  # seconds they have to come in, and an idle connection stays
LAST = 30  # seconds the requests under way have to end once the service is asked to stop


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
                         workers_kill_timeout=LAST, **how(requests_max))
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
