"""The process of the service that answers: it holds the store, and ends with
the one that started it."""

import contextlib
import ctypes
import logging
import multiprocessing
import os
import signal
import socket
import threading
import time

from .. import telemetry
from ..domain.errors import DockError
from ..runtime import known_callers, limits, open_store
from .cli import log_lines
from .http.app import Dock, create_app
from .serving import ENOUGH, LISTENS, is_this_machine

MMAP_THRESHOLD, ARENA_MAX = -3, -8  # what glibc's malloc.h calls them
DIES_WITH = 1  # Linux's PR_SET_PDEATHSIG


def app():
    """What it answers with."""
    log_lines(telemetry.trace_shown)
    _end_with_parent()
    host, port = os.environ[LISTENS].split(" ")
    file_max, requests_max, stalled = limits()
    _allow_files(4 * requests_max)
    _give_memory_back()
    sending = telemetry.start()
    try:
        store = open_store(_stop)
    except (DockError, OSError) as error:
        logging.error("dock serve: %s: %s", type(error).__name__, error)
        telemetry.event("dock did not start", level=logging.ERROR, error=error)
        sending.close()
        os._exit(1)

    def stopped():
        try:
            store.close()
        finally:
            sending.close()
    return create_app(Dock(store, known_callers(), file_max), requests_max, stalled,
                      started=lambda: threading.Thread(target=_say, args=(host, int(port)), daemon=True).start(),
                      stopped=stopped, enough=ENOUGH)


def _say(host, port):
    """Say where the service listens, once it does."""
    there = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
    while True:
        try:
            socket.create_connection((there, port), timeout=1).close()
            break
        except OSError:
            time.sleep(0.01)
    logging.info("the dock listens on http://%s:%d", f"[{host}]" if ":" in host else host, port)
    if not is_this_machine(host):
        logging.warning("other machines may reach this address, where tokens and files go unencrypted: let them in "
                        "through a server that speaks HTTPS")


def _stop():
    """Stop the service as whoever runs it would."""
    os.kill(os.getppid(), signal.SIGTERM)


def _end_with_parent():
    """Have this process killed when the one that started it is: it would go on holding the store."""
    with contextlib.suppress(OSError, AttributeError):  # only Linux has it
        ctypes.CDLL(None).prctl(DIES_WITH, signal.SIGKILL)
    if os.getppid() != multiprocessing.parent_process().pid:  # it ended before this was asked
        os._exit(1)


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


def _give_memory_back():
    """Have a piece of a file go back to the system once it was sent. glibc
    otherwise keeps for each thread what its largest pieces took."""
    with contextlib.suppress(OSError, AttributeError):  # only glibc has it
        change = ctypes.CDLL(None).mallopt
        change(MMAP_THRESHOLD, 256 << 10)
        change(ARENA_MAX, 4)
