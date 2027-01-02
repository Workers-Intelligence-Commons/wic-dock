"""The dock's service as its callers meet it: over HTTP, on a free port, over a folder or a bucket."""

import asyncio
import contextlib
import hashlib
import os
import re
import resource
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import boto3
import httpx
import pytest
from granian.server.embed.asyncio import Server
from moto import mock_aws

from dock.adapters.bucket import Bucket
from dock.adapters.folder import Folder
from dock.services.store import Store
from dock.controllers.http.app import Dock, create_app
from dock.controllers.serving import HEADERS_TIME, how
from dock.runtime import FILE_MAX, REQUESTS_MAX, STALLED

TOKEN = "a-token-of-the-tests"
DOCK = [sys.executable, "-c", "from dock.controllers.cli import entry; entry()"]


def answers_at(port) -> bool:
    with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", port), timeout=1):
        return True
    return False


class Served:
    """The service in this process, over the files of one kind. client asks
    it with a token, anyone without."""

    limits, waits, claim = {}, {}, None  # what a test sets, then restarts

    def __init__(self, kind, folder):
        self.kind, self.folder = kind, folder
        self.start()

    def start(self):
        self.store = Store(self.kind, self.folder, self.claim and self.claim())
        self.store.open()
        with socket.create_server(("127.0.0.1", 0)) as free:
            port = free.getsockname()[1]
        self.url, self.ended = f"http://127.0.0.1:{port}", threading.Event()
        self.thread = threading.Thread(target=lambda: asyncio.run(self.serve(port)))
        self.thread.start()
        until(lambda: answers_at(port))
        self.anyone = httpx.Client(base_url=self.url, timeout=60)
        self.client = httpx.Client(base_url=self.url, timeout=60, headers={"Authorization": f"Bearer {TOKEN}"})

    async def serve(self, port):
        """The server of the program, in this process: what it runs in is the only thing the tests change."""
        most = self.limits.get("requests_max", REQUESTS_MAX)
        known = {hashlib.sha256(TOKEN.encode()).hexdigest(): "tests"}
        app = create_app(Dock(self.store, known, self.limits.get("file_max", FILE_MAX)), most, self.waits.get("stalled", STALLED))
        server = Server(app, address="127.0.0.1", port=port,
                        **how(most, self.waits.get("headers_time", HEADERS_TIME)))
        serving = asyncio.ensure_future(server.serve())
        await asyncio.to_thread(self.ended.wait)
        server.stop()
        await asyncio.wait([serving], timeout=5)

    def stop(self):
        self.anyone.close()
        self.client.close()
        self.ended.set()
        self.thread.join(30)
        self.store.close()

    def restart(self):
        """What the service knew is gone: only what its files say is left."""
        self.stop()
        self.start()

    def put(self, key, data, **query):
        return self.client.put("/v1/file", params={"key": key, **query}, content=data)

    def get(self, key, **headers):
        return self.anyone.get("/v1/file", params={"key": key}, headers=headers)


@pytest.fixture
def bucket(monkeypatch):
    """A client of an S3 that answers inside this process, and holds one bucket, wic-test."""
    for name, value in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
                        "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    with mock_aws():
        client = boto3.client("s3")
        client.create_bucket(Bucket="wic-test")
        yield client


@pytest.fixture(params=["folder", "bucket"])
def dock(request, tmp_path):
    if request.param == "folder":
        (tmp_path / "dock").mkdir()
        kind = Folder(tmp_path / "dock")
    else:
        kind = Bucket(request.getfixturevalue("bucket"), "wic-test", "some/prefix", part=5 << 20)  # S3's smallest part
    served = Served(kind, tmp_path / "incoming")
    yield served
    served.stop()


class Program:
    """`dock serve` as a program of its own, over tmp_path/dock."""

    def __init__(self, folder):
        self.folder, self.process = folder, None
        (folder / "dock").mkdir(exist_ok=True)
        (folder / "tokens").write_text(f"tests {hashlib.sha256(TOKEN.encode()).hexdigest()}\n", encoding="utf-8")
        self.log = folder / "serve.log"

    def settings(self, **more):
        kept = {name: value for name, value in os.environ.items() if not name.startswith("DOCK")}
        return {**kept, "DOCK_STORE": (self.folder / "dock").as_uri(), "DOCK_TOKENS": str(self.folder / "tokens"),
                **more}

    def start(self, port=0, first="", limits=(), **settings):
        """first: what each of its processes runs before anything else. limits: (what, how much) of the resource
        module, for the program alone."""
        before = self.start_asked(first, limits, port, **settings)
        limit = time.monotonic() + 60
        while not (found := re.search(rb"listens on (http://\S+)", self.log.read_bytes()[before:])):
            assert self.process.poll() is None and time.monotonic() < limit, self.log.read_text()
            time.sleep(0.02)
        self.url = found[1].decode()
        return self

    def start_asked(self, first="", limits=(), port=0, **settings) -> int:
        """Start it without waiting for it. What its log held before, in bytes."""
        (self.folder / "first").mkdir(exist_ok=True)
        (self.folder / "first" / "sitecustomize.py").write_text(first)
        settings |= {"PYTHONPATH": str(self.folder / "first")} if first else {}
        def limit_it():
            for what, most in limits:
                resource.setrlimit(what, (most, most))

        before = self.log.stat().st_size if self.log.exists() else 0
        with open(self.log, "ab") as log:
            self.process = subprocess.Popen([*DOCK, "serve", "--port", str(port)], stderr=log, cwd=self.folder,
                                            env=self.settings(**settings),
                                            preexec_fn=limit_it if limits else None)
        return before

    @contextlib.contextmanager
    def client(self):
        """Asks it with a token."""
        with httpx.Client(base_url=self.url, timeout=60, headers={"Authorization": f"Bearer {TOKEN}"}) as client:
            yield client

    @property
    def worker(self) -> int:
        """The process that answers."""
        children = Path(f"/proc/{self.process.pid}/task/{self.process.pid}/children").read_text().split()
        return max(map(int, children), key=lambda one: Path(f"/proc/{one}/statm").read_text().split()[1].zfill(12))

    def memory(self, most=False) -> int:
        """The bytes of memory it holds now, or the most it held."""
        said = Path(f"/proc/{self.worker}/status").read_text()
        return int(re.search(rf"{'VmHWM' if most else 'VmRSS'}:\s+(\d+)", said)[1]) * 1024

    def kill(self):
        self.process.kill()
        self.process.wait(30)


@pytest.fixture
def program(tmp_path):
    program = Program(tmp_path)
    yield program
    if program.process is not None:
        with contextlib.suppress(ProcessLookupError):
            program.process.kill()
        program.process.wait(30)


class Link:
    """A connection to a server that says and reads exactly what a test says."""

    def __init__(self, url, small=False):
        """small: with as little room as the system gives for what is not read yet."""
        host, port = url.removeprefix("http://").split(":")
        self.socket = socket.socket()
        if small:
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        self.socket.settimeout(30)
        self.socket.connect((host, int(port)))

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.socket.close()

    def say(self, *said):
        self.socket.sendall(b"".join(one if isinstance(one, bytes) else one.encode("latin-1") for one in said))
        return self

    def ask(self, method, path, *headers, body=b"", token=TOKEN):
        lines = [f"{method} {path} HTTP/1.1", "Host: dock", *([f"Authorization: Bearer {token}"] if token else []),
                 *headers]
        return self.say("\r\n".join(lines), "\r\n\r\n", body)

    def read(self, most=1 << 16) -> bytes:
        return self.socket.recv(most)

    def rest(self) -> bytes:
        """Everything until the other side ends, however it does."""
        found = bytearray()
        with contextlib.suppress(ConnectionError):
            while data := self.read():
                found += data
        return bytes(found)

    def answer(self) -> tuple[int, dict, bytes]:
        """(status, headers, body) of the next answer, whose length must be said."""
        file = self.socket.makefile("rb")
        status = int(file.readline().split()[1])
        headers = {}
        while line := file.readline().strip():
            name, _, value = line.decode("latin-1").partition(":")
            headers[name.lower()] = value.strip()
        return status, headers, file.read(int(headers.get("content-length", 0)))


def until(true, seconds=30):
    """Wait for something to be so."""
    limit = time.monotonic() + seconds
    while not (found := true()):
        assert time.monotonic() < limit, "it never came"
        time.sleep(0.01)
    return found


@pytest.fixture
def link():
    return Link


@pytest.fixture
def program_of(tmp_path):
    """Several programs over the same files or not: program_of(folder name)."""
    started = []

    def make(name):
        (tmp_path / name).mkdir(exist_ok=True)
        started.append(Program(tmp_path / name))
        return started[-1]
    yield make
    for one in started:
        one.kill()


@pytest.fixture
def token():
    return TOKEN
