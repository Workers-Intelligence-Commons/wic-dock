"""The dock's service as a program: its settings, its socket and its end."""

import contextlib
import ctypes
import ipaddress
import logging
import signal
import socket

import uvicorn

from dock.errors import DockSettingError
from dock.opening import number, open_store
from dock.service import FILE_MAX, REQUESTS_MAX, Service
from dock.settings import setting
from dock.tokens import listed_tokens, read_tokens

from .connections import STALLED, connection

CALLERS, TOKENS = "DOCK_CALLERS", "DOCK_TOKENS"
FILE, REQUESTS, STALL = "DOCK_MAX_FILE_BYTES", "DOCK_MAX_REQUESTS", "DOCK_STALL_SECONDS"
MMAP_THRESHOLD, ARENA_MAX = -3, -8  # what glibc's malloc.h calls them
LAST = 30  # seconds the requests under way have to end once the service is asked to stop


def server(service, stalled=STALLED, last=LAST, **how) -> uvicorn.Server:
    """What answers for the service. It takes more connections than requests:
    one past the requests is told that the dock is busy."""
    return uvicorn.Server(uvicorn.Config(
        service.app, log_config=None, access_log=False, http=connection(2 * service.requests_max, stalled, **how),
        ws="none", loop="asyncio", lifespan="off", timeout_graceful_shutdown=last, server_header=False))


def serve(host, port):
    """Answer until the program is asked to stop."""
    path, callers = setting(TOKENS), setting(CALLERS)
    if (path is None) == (callers is None):
        raise DockSettingError(f"set one of {CALLERS} and {TOKENS}: who may write, as a name then the sha256 of its "
                               f"token, one after a comma or in a file with one on each line")
    tokens = listed_tokens(callers) if path is None else read_tokens(path)
    file_max, requests_max, stalled = number(FILE, FILE_MAX), number(REQUESTS, REQUESTS_MAX), number(STALL, STALLED)
    _allow_files(4 * requests_max)
    _give_memory_back()
    for asked in (signal.SIGTERM, signal.SIGINT):  # SIGINT is ignored in what a shell starts in the background
        signal.signal(asked, _stop)
    store = None
    try:
        store = open_store()
        listening = socket.create_server((host, port), family=socket.AF_INET6 if ":" in host else socket.AF_INET,
                                         backlog=2048)
        shown = f"[{host}]" if ":" in host else host
        logging.info("the dock listens on http://%s:%d", shown, listening.getsockname()[1])
        if not is_this_machine(host):
            logging.warning("other machines may reach this address, where tokens and files go unencrypted: let them in "
                            "through a server that speaks HTTPS")
        server(Service(store, tokens, file_max, requests_max), stalled).run(sockets=[listening])
    except KeyboardInterrupt:
        logging.info("the dock stops, as asked")
    finally:
        if store is not None:
            store.close()


def _stop(*_):
    """What ends the program from its terminal does it from anywhere, so the
    store is left as one that nobody uses."""
    raise KeyboardInterrupt


def is_this_machine(host) -> bool:
    """Whether only this machine is reached under that name or address."""
    with contextlib.suppress(ValueError):
        return ipaddress.ip_address(host).is_loopback
    return host == "localhost" or host.endswith(".localhost")


def _give_memory_back():
    """Have a piece of a file go back to the system once it was sent. glibc
    otherwise keeps for each thread what its largest pieces took."""
    with contextlib.suppress(OSError, AttributeError):  # only glibc has it
        change = ctypes.CDLL(None).mallopt
        change(MMAP_THRESHOLD, 256 << 10)
        change(ARENA_MAX, 4)


def _allow_files(wanted):
    """Let this process hold as many files and connections open as it may
    need, where the system lets it."""
    try:
        import resource
    except ImportError:  # Windows has no such limit
        return
    now, most = resource.getrlimit(resource.RLIMIT_NOFILE)
    wanted = wanted if most == resource.RLIM_INFINITY else min(wanted, most)
    if now != resource.RLIM_INFINITY and now < wanted:
        resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, most))
