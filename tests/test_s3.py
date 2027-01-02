"""The dock on a real S3-compatible server (SeaweedFS in Docker), reached through a server of this test that cuts,
slows and refuses what passes through it."""

import hashlib
import json
import os
import random
import re
import secrets
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path

import boto3
import httpx
import pytest
from botocore.config import Config

from dock.runtime import s3_client

pytestmark = pytest.mark.docker

IMAGE = "chrislusf/seaweedfs@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef"  # 4.59, Apache-2.0
KEYS = {"access_key_id": "test", "secret_access_key": "test-secret"}
MIB = 1 << 20
WAITED = 90


def docker(*args) -> str:
    ended = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=300)
    assert ended.returncode == 0, ended.stderr
    return ended.stdout.strip()


def until(true, seconds=60):
    limit = time.monotonic() + seconds
    while not (found := true()):
        assert time.monotonic() < limit, "it never came"
        time.sleep(0.05)
    return found


@pytest.fixture(scope="module")
def s3(tmp_path_factory):
    """The address of a server that holds one bucket, wic-test."""
    config = tmp_path_factory.mktemp("s3") / "s3.json"
    config.write_text(json.dumps({"identities": [
        {"name": "dock", "actions": ["Admin", "Read", "Write", "List"], "credentials": [
            {"accessKey": KEYS["access_key_id"], "secretKey": KEYS["secret_access_key"]}]},
        {"name": "limited", "actions": [f"{action}:wic-test/limited/*" for action in ("Read", "Write", "List")], "credentials": [
            {"accessKey": "limited", "secretKey": "limited-secret"}]}]}))
    config.chmod(0o644)
    name = f"essai-dock-s3-{secrets.token_hex(3)}"
    for left in reversed(range(5)):
        with socket.create_server(("127.0.0.1", 0)) as free:
            port = free.getsockname()[1]
        try:
            docker("run", "-d", "--name", name, "--label", "essai-dock", "-m", "1g", "-p", f"127.0.0.1:{port}:8333", "-v",
                   f"{config}:/s3.json:ro", IMAGE, "server", "-dir=/data", "-s3", "-s3.config=/s3.json", "-volume.max=30",
                   "-master.volumeSizeLimitMB=512")
            break
        except AssertionError as error:  # another program took the port meanwhile
            subprocess.run(["docker", "rm", "-f", "-v", name], capture_output=True, timeout=60)
            if not left or "address already in use" not in str(error):
                raise
    try:
        client = s3_client(KEYS | {"endpoint_url": f"http://127.0.0.1:{port}"})

        def made():
            try:
                return client.create_bucket(Bucket="wic-test")
            except Exception:  # not up yet
                return False
        until(made, WAITED)
        yield port
    finally:
        docker("rm", "-f", "-v", name)


class Between:
    """A server between the dock and its store. What passes is what fault(method, path) says, for each request:
    None (as it is), a number (that status, as S3 says it), ("up", n) or ("down", n) (cut after n bytes of the body),
    ("lost",) (the store does it, its answer never comes), ("wait", seconds), ("slow", bytes a second)."""

    def __init__(self, port):
        self.port, self.fault, self.seen = port, lambda method, path: None, []
        self.server = socket.create_server(("127.0.0.1", 0), backlog=200)
        self.url = f"http://127.0.0.1:{self.server.getsockname()[1]}"
        threading.Thread(target=self._take, daemon=True).start()

    def _take(self):
        while True:
            try:
                link, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self._pass, args=(link,), daemon=True).start()

    @staticmethod
    def _head(file):
        lines = []
        while (line := file.readline()) not in (b"\r\n", b""):
            lines.append(line)
        found = re.search(rb"\r\ncontent-length: *(\d+)", b"\r\n" + b"".join(lines).lower().replace(b"\r\n", b"\r\n"))
        found = found or re.search(rb"content-length: *(\d+)", b"".join(lines).lower())
        return b"".join(lines), int(found[1]) if found else 0

    def _pass(self, link):
        with link, socket.create_connection(("127.0.0.1", self.port)) as store:
            asked, answered = link.makefile("rb"), store.makefile("rb")
            try:
                while True:
                    head, size = self._head(asked)
                    if not head:
                        return
                    method, path = head.split(b" ")[:2]
                    method, path = method.decode(), path.decode()
                    fault = self.fault(method, path)
                    self.seen.append((method, path, fault))
                    if isinstance(fault, int):
                        if b"100-continue" not in head.lower():
                            asked.read(size)
                        body = b"<?xml version='1.0'?><Error><Code>SlowDown</Code><Message>no</Message></Error>"
                        link.sendall(b"HTTP/1.1 %d No\r\nContent-Type: application/xml\r\nContent-Length: %d\r\n"
                                     b"Connection: close\r\n\r\n" % (fault, len(body)) + body)
                        return
                    what, much = fault if fault and len(fault) == 2 else (fault and fault[0], None)
                    if what == "wait":
                        time.sleep(much)
                    if b"100-continue" in head.lower():
                        link.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
                        head = re.sub(rb"(?i)expect: *100-continue\r\n", b"", head)
                    store.sendall(head + b"\r\n")
                    if self._bytes(asked, store, size, what == "up", much):
                        return
                    head, size = self._head(answered)
                    if what == "lost":
                        answered.read(0 if method == "HEAD" else size)
                        return
                    link.sendall(head + b"\r\n")
                    bodiless = method == "HEAD" or b" 204 " in head[:20] or b" 304 " in head[:20]
                    if b"transfer-encoding: chunked" in head.lower() and not bodiless:
                        while size := int((line := answered.readline()).split(b";")[0], 16):
                            link.sendall(line + answered.read(size + 2))
                        link.sendall(line + answered.readline())
                    elif not bodiless and self._bytes(answered, link, size, what == "down", much,
                                                      much if what == "slow" else None):
                        return
            except (OSError, ValueError):
                return

    @staticmethod
    def _bytes(source, target, size, cut, much, pace=None) -> bool:
        """Whether it was cut."""
        if cut:
            size = min(size, much)
        while size:
            data = source.read(min(size, 64 << 10 if pace is None else 16 << 10))
            if not data:
                return True
            target.sendall(data)
            size -= len(data)
            if pace:
                time.sleep(len(data) / pace)
        return cut

    def close(self):
        self.server.close()


@pytest.fixture
def between(s3):
    one = Between(s3)
    yield one
    one.close()


@pytest.fixture
def store(s3):
    """The bucket itself, asked past the server between."""
    client = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{s3}", aws_access_key_id="test", region_name="us-east-1",
                          aws_secret_access_key="test-secret", config=Config(retries={"total_max_attempts": 5, "mode": "standard"}))
    return client


@pytest.fixture
def served(program, between, request):
    """The program on a prefix of the bucket of its own."""
    prefix = hashlib.sha256(request.node.nodeid.encode()).hexdigest()[:12]
    program.prefix = prefix
    program.s3 = {"DOCK_STORE": f"s3://wic-test/{prefix}", "DOCK_STORE_ACCESS_KEY_ID": "test",
                  "DOCK_STORE_SECRET_ACCESS_KEY": "test-secret", "DOCK_STORE_ENDPOINT_URL": between.url,
                  "XDG_CACHE_HOME": str(program.folder / "cache")}
    program.start(**program.s3)
    return program


def uploads(store, prefix):
    return store.list_multipart_uploads(Bucket="wic-test", Prefix=f"{prefix}/").get("Uploads") or []


def noise(seed, size):
    return random.Random(seed).randbytes(size)


LARGE = 150 * MIB  # three parts


def test_files_of_every_size_go_and_come_back_whatever_is_cut_once(served, between, store):
    large = noise(1, LARGE)
    seen = {}

    def each_once(fault):
        def chosen(method, path):
            if f"/{served.prefix}/" not in path or ".dock" in path:
                return None
            seen[method, path] = seen.get((method, path), 0) + 1
            return fault if seen[method, path] == 1 else None
        return chosen
    with served.client() as client:
        for number, fault in enumerate([None, ("up", 5 * MIB), ("up", 0), ("down", 100_000), ("down", 0), 503, 500, ("lost",)]):
            seen.clear()
            between.fault = each_once(fault)
            for key, data in ((f"f{number}/large", large), (f"f{number}/small", b"x"), (f"f{number}/one-part", large[:20 * MIB])):
                answer = client.put("/v1/file", params={"key": key}, content=data)
                assert answer.status_code == 200, (fault, answer.text)
                found = client.get("/v1/file", params={"key": key})
                assert hashlib.sha256(found.content).digest() == hashlib.sha256(data).digest(), fault
            between.fault = lambda method, path: None
            left = uploads(store, served.prefix)
            # one that began without its answer coming is not known to be the service's: it stays
            assert len(left) <= isinstance(fault, tuple)
            for one in left:
                store.abort_multipart_upload(Bucket="wic-test", Key=one["Key"], UploadId=one["UploadId"])
            for key in ("large", "small", "one-part"):
                client.delete("/v1/file", params={"key": f"f{number}/{key}"})


def test_a_store_that_always_cuts_fails_the_request_and_leaves_what_was_there(served, between, store):
    old, new = noise(2, 70 * MIB), noise(3, 70 * MIB)
    with served.client() as client:
        client.timeout = 300
        assert client.put("/v1/file?key=file", content=old).is_success
        between.fault = lambda method, path: ("up", MIB) if "partNumber" in path else None
        answer = client.put("/v1/file?key=file", content=new)
        assert (answer.status_code, answer.json()["code"]) == (503, "unavailable")
        between.fault = lambda method, path: None
        assert client.get("/v1/file?key=file").content == old
        assert uploads(store, served.prefix) == []
        between.fault = lambda method, path: 503 if path.startswith(f"/wic-test/{served.prefix}/f") else None
        assert client.get("/v1/file?key=file").json()["code"] == "unavailable"
        assert client.get("/v1/record?key=file").json()["code"] in ("unavailable", "record_too_large")
        between.fault = lambda method, path: None
        assert client.put("/v1/file?key=file", content=new).is_success
        assert client.get("/v1/file?key=file").content == new


def test_parts_that_cannot_be_given_up_at_once_are_later(served, between, store):
    with served.client() as client:
        client.timeout = 300
        between.fault = lambda method, path: 500 if "partNumber" in path or method == "DELETE" else None
        assert client.put("/v1/file?key=file", content=noise(4, 70 * MIB)).status_code == 503
        assert len(uploads(store, served.prefix)) == 1
        between.fault = lambda method, path: None
        assert client.put("/v1/file?key=other", content=b"x").is_success
        assert uploads(store, served.prefix) == []


def test_the_parts_of_an_upload_the_service_died_in_are_removed_when_it_starts(served, between, store):
    with served.client() as client:
        assert client.put("/v1/file?key=file", content=b"old").is_success
        between.fault = lambda method, path: ("wait", 3) if "partNumber=2" in path else None
        cut = []

        def upload():
            try:
                client.put("/v1/file?key=file", content=noise(5, LARGE))
            except httpx.TransportError as error:
                cut.append(error)
        sending = threading.Thread(target=upload)
        sending.start()
        until(lambda: any("partNumber=2" in path for _, path, _ in between.seen))
        served.process.send_signal(signal.SIGKILL)
        sending.join(30)
    assert cut and len(uploads(store, served.prefix)) == 1
    between.fault = lambda method, path: None
    theirs = store.create_multipart_upload(Bucket="wic-test", Key=f"{served.prefix}/file")["UploadId"]
    began = time.monotonic()
    served.start(**served.s3)
    assert time.monotonic() - began < 20  # it knows its own claim: it does not wait
    assert [one["UploadId"] for one in uploads(store, served.prefix)] == [theirs]  # of another program, for all it knows
    with served.client() as client:
        assert client.get("/v1/file?key=file").content == b"old"
    assert not list((served.folder / "cache").rglob("incoming/*"))


def test_a_store_that_stops_and_comes_back_is_unavailable_then_there(served, between):
    with served.client() as client:
        client.timeout = 200
        assert client.put("/v1/file?key=a", content=b"x").is_success
        between.fault = lambda method, path: 503
        assert client.get("/v1/health").json()["code"] == "unavailable"
        assert client.put("/v1/file?key=b", content=b"x").json()["code"] == "unavailable"
        assert client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=b"1\n").json()["code"] == "unavailable"
        between.fault = lambda method, path: ("wait", 600)
        began = time.monotonic()
        assert client.get("/v1/health").json()["code"] == "unavailable"
        assert time.monotonic() - began < 30
        between.fault = lambda method, path: None
        until(lambda: client.get("/v1/health").status_code == 204, 120)
        assert client.get("/v1/file?key=a").content == b"x"
        assert client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=b"1\n").is_success
        assert client.get("/v1/runs/r/files/log").content == b"1\n"


def test_readers_that_stop_cost_little_on_a_bucket_and_slow_ones_get_it_all(served, link):
    data = noise(6, 200 * MIB)
    with served.client() as client:
        client.timeout = 300
        assert client.put("/v1/file?key=file", content=data).is_success
        before = served.memory()
        links = [link(served.url, small=True).ask("GET", "/v1/file?key=file") for _ in range(60)]
        for one in links:
            assert one.read(100).startswith(b"HTTP/1.1 200")
        time.sleep(12)  # past the time after which what waits for a reader is let go
        for _ in range(2):  # while others are served
            assert client.get("/v1/file?key=file").content == data
        time.sleep(2)
        assert served.memory() - before < 60 * 3 * MIB + 150 * MIB  # it was several parts of 8 MiB for each
        one, body = links[0], bytearray()
        one.socket.settimeout(120)
        while len(body) < len(data):
            body += one.read(MIB)
        assert data.endswith(body[-190 * MIB:])
        for other in links:
            other.socket.close()
        assert client.get("/v1/file?key=file").content == data


def test_a_slow_store_is_waited_for(served, between):
    data = noise(7, 6 * MIB)
    with served.client() as client:
        assert client.put("/v1/file?key=file", content=data).is_success
        between.fault = lambda method, path: ("slow", MIB) if method == "GET" and path.endswith("/file") else None
        assert client.get("/v1/file?key=file").content == data


def test_keys_limited_to_the_prefix_are_enough_and_others_are_refused_in_one_line(program, between):
    limited = {"DOCK_STORE_ACCESS_KEY_ID": "limited", "DOCK_STORE_SECRET_ACCESS_KEY": "limited-secret",
               "DOCK_STORE_ENDPOINT_URL": between.url, "XDG_CACHE_HOME": str(program.folder / "cache")}
    program.start(DOCK_STORE="s3://wic-test/limited", **limited)
    large = noise(6, 70 * MIB)
    with program.client() as client:
        for key, data in (("large", large), ("small", b"x")):
            assert client.put("/v1/file", params={"key": key}, content=data).is_success
            assert client.get("/v1/file", params={"key": key}).content == data
        assert [one["key"] for one in client.get("/v1/files?prefix=").json()["files"]] == ["large", "small"]
        assert client.delete("/v1/file?key=large").is_success
    program.process.send_signal(signal.SIGTERM)
    assert program.process.wait(30) == 0
    before = len(program.log.read_text())
    with pytest.raises(AssertionError, match="cannot be used with these settings"):
        program.start(DOCK_STORE="s3://wic-test/elsewhere", **limited)
    [said] = program.log.read_text()[before:].splitlines()
    assert "AccessDenied" in said


def test_a_bucket_serves_one_service_at_a_time(served, between, program_of):
    """Even from another machine, which holds none of its locks."""
    other = program_of("other machine")
    settings = served.s3 | {"XDG_CACHE_HOME": str(other.folder / "cache")}
    short = "import dock.adapters.claim as c; c.EVERY, c.UNTIL = 1.0, 3.0; c.Claim.__init__.__defaults__ = (1.0, 3.0)"
    served.kill()
    served.start(first=short, **served.s3)
    with pytest.raises(AssertionError, match="another dock service"):
        other.start(first=short, **settings)
    with served.client() as client:
        assert client.put("/v1/file?key=a", content=b"x").is_success
    both = served.process.pid, served.worker
    for one in both:
        os.kill(one, signal.SIGSTOP)  # as a machine that sleeps
    other.start(first=short, **settings)
    with other.client() as client:
        assert client.put("/v1/file?key=a", content=b"other").is_success
        for one in both:
            os.kill(one, signal.SIGCONT)
        served.process.wait(30)  # it finds out, and stops
        assert client.get("/v1/file?key=a").content == b"other"
    assert "another dock service has this store" in served.log.read_text()


def test_uploads_and_downloads_at_once_are_whole(served, between):
    """Eight callers at once, on a store that fails now and then."""
    chance, lock = random.Random(9), threading.Lock()

    def now_and_then(method, path):
        with lock:
            return chance.choice([503, ("up", 1000), ("down", 1000)]) if chance.random() < 0.04 and "file" in path else None
    between.fault = now_and_then
    wrong = []

    def one(number):
        with served.client() as client:
            client.timeout = 300
            for turn in range(3):
                data = noise((number, turn).__hash__(), chosen := [1000, 9 * MIB, 70 * MIB][(number + turn) % 3])
                sent = client.put(f"/v1/file?key=file{number}", content=data)
                if sent.status_code != 503:
                    found = client.get(f"/v1/file?key=file{number}")
                    if not sent.is_success or (found.status_code != 503 and found.content != data):
                        wrong.append((number, turn, chosen, sent.status_code, found.status_code))
    threads = [threading.Thread(target=one, args=(number,)) for number in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(400)
    assert wrong == []
    assert "Traceback" not in served.log.read_text()


def test_an_old_dock_on_a_real_bucket_is_opened(served, store):
    import zipfile

    from tests.test_old_docks import HERE, check
    served.kill()
    for item in store.list_objects_v2(Bucket="wic-test", Prefix=f"{served.prefix}/").get("Contents", []):
        store.delete_object(Bucket="wic-test", Key=item["Key"])
    given = json.loads(Path(HERE / "before-split.json").read_text())["bucket"]
    with zipfile.ZipFile(HERE / "before-split-bucket.zip") as packed:
        for name in packed.namelist():
            store.put_object(Bucket="wic-test", Key=f"{served.prefix}/{name}", Body=packed.read(name))
    served.start(**served.s3)
    with httpx.Client(base_url=served.url, timeout=60) as client:
        check(client, given)
