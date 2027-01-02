"""The limits openapi.yaml gives: each refuses what is past it with its own code, at the cost of little memory, and
leaves alone what an honest caller sends."""

import json
import os
import random
import re
import threading
import time
import tracemalloc
from pathlib import Path

import httpx
import pytest

from dock.domain import records
from dock.domain.errors import RecordTooLarge
from dock.adapters.bucket import Bucket

MIB = 1 << 20
NOISE = random.Random(8).randbytes(MIB)
WRITER = {"Authorization": "Bearer a-token-of-the-tests"}


def noise(mib):
    for _ in range(mib):
        yield NOISE


def until(true, seconds=30):
    limit = time.monotonic() + seconds
    while not (found := true()):
        assert time.monotonic() < limit, "it never came"
        time.sleep(0.01)
    return found


# Records

def test_a_record_of_the_largest_size_is_taken_and_one_byte_more_is_not(dock):
    dock.limits, most = {}, 100_000
    dock.store.record_max = most
    size = len(records.sealed({"id": ""}, most)[1])
    for more, status in ((0, 200), (1, 413)):
        record = {"id": "x" * (most - size + more)}
        answer = dock.client.put("/v1/record", params={"key": f"r{more}"}, json=record)
        assert answer.status_code == status
        if status == 200:
            assert dock.anyone.get("/v1/record", params={"key": "r0"}).json() == answer.json()
        else:
            assert answer.json()["code"] == "record_too_large"
            assert dock.anyone.get("/v1/record", params={"key": "r1"}).status_code == 404


def test_a_file_larger_than_a_record_is_not_read_as_one(dock):
    dock.store.record_max = 100_000
    for data in (NOISE, b" " * MIB, b'{"a": 1}' + b" " * MIB):
        dock.put("file", data)
        read, real = [], dock.kind.read
        dock.kind.read = lambda name, start=0, length=None: read.append(length) or real(name, start, length)
        answer = dock.anyone.get("/v1/record", params={"key": "file"})
        dock.kind.read = real
        assert (answer.status_code, answer.json()["code"]) == (413, "record_too_large")
        assert sum(read) <= 64 << 10  # at most where a compressed file's frames are
        assert dock.get("file").content == data


def test_a_record_that_grows_as_it_is_stored_is_refused_before_it_grew():
    """Each value of a list takes a line, indented by how deep it is."""
    deep = json.loads("[" * 200 + ",".join("0" * 400_000) + "]" * 200)  # 80 MB once indented
    tracemalloc.start()
    try:
        with pytest.raises(RecordTooLarge):
            records.sealed({"a": deep}, MIB)
        assert tracemalloc.get_traced_memory()[1] < 8 * MIB
    finally:
        tracemalloc.stop()


def test_reading_anything_as_a_record_never_kills_the_service(program):
    """What the review found: 1.5 GiB read into memory by a request anyone may send."""
    program.start(DOCK_MAX_RECORD_BYTES=str(4 * MIB))
    with program.client() as client:
        assert client.put("/v1/file?key=big", content=noise(400)).status_code == 200
        assert client.put("/v1/file?key=zeros", content=(bytes(MIB) for _ in range(400))).status_code == 200
        before = program.memory()
        for key in ("big", "zeros") * 3:
            assert client.get(f"/v1/record?key={key}").json()["code"] == "record_too_large"
        assert client.put("/v1/record?key=r", content=noise(100)).json()["code"] == "record_too_large"
        assert client.put("/v1/record?key=r", content=b'{"a": "' + b"x" * (5 * MIB) + b'"}').status_code == 413
        assert program.memory(most=True) - before < 60 * MIB
        assert client.get("/v1/health").status_code == 204


# Files

def test_a_file_past_the_limit_is_refused_as_soon_as_it_is_known(dock, link, token):
    dock.limits = {"file_max": MIB}
    dock.restart()
    assert dock.put("file", NOISE).status_code == 200
    for method, path in (("PUT", "/v1/file?key=file"), ("PUT", "/v1/results/s/f"), ("PUT", "/v1/runs/r/files/whole"),
                         ("POST", "/v1/runs/r/files/lines/lines?writer=w&sequence=1")):
        said = dock.client.request(method, path, content=NOISE + b"x")
        unsaid = dock.client.request(method, path, content=iter([NOISE, b"x"]))
        for answer in (said, unsaid):
            assert (answer.status_code, answer.json()["code"]) == (413, "file_too_large"), path
        with link(dock.url) as one:  # its length alone is enough: no byte of it is awaited
            status, headers, body = one.ask(method, path, f"Content-Length: {1 << 50}", "Expect: 100-continue").answer()
            assert status == 413 and json.loads(body)["code"] == "file_too_large" and headers["connection"] == "close"
    assert dock.get("file").content == NOISE and not list(dock.folder.iterdir())
    assert dock.anyone.get("/v1/runs").json() == []


# Requests at once

def test_past_the_requests_it_takes_the_dock_says_it_is_busy_and_health_still_answers(dock, link):
    dock.limits = {"requests_max": 3}
    dock.restart()
    dock.put("file", b"x" * 1000)
    links = [link(dock.url).ask("PUT", f"/v1/file?key=slow{n}", "Content-Length: 5", body=b"ab") for n in range(3)]
    until(lambda: dock.anyone.get("/v1/file?key=file").status_code == 503)
    answer = dock.anyone.get("/v1/file", params={"key": "file"})
    assert (answer.status_code, answer.json()["code"]) == (503, "busy") and int(answer.headers["retry-after"]) > 0
    assert dock.client.put("/v1/file?key=other", content=NOISE).json()["code"] == "busy"
    assert dock.anyone.head("/v1/file", params={"key": "file"}).status_code == 503
    assert dock.anyone.get("/v1/health").status_code == 204
    for one in links:  # those under way go on
        assert one.say(b"cde").answer()[0] == 200
        one.socket.close()
    assert dock.get("file").status_code == 200 and dock.get("slow0").content == b"abcde"


def test_connections_past_twice_the_requests_are_cut_and_the_others_serve(program, link):
    program.start(DOCK_MAX_REQUESTS="4")

    def held():
        return len(os.listdir(f"/proc/{program.worker}/fd"))
    before = held()
    with program.client() as client:
        assert client.get("/v1/health").status_code == 204  # one connection, kept
        [kept] = client._transport._pool.connections
        links = [link(program.url) for _ in range(200)]
        until(lambda: held() - before <= 8, 5)
        assert client.get("/v1/health").status_code == 204
        assert client._transport._pool.connections == [kept]
        for one in links:
            one.socket.close()


# Callers that stop, and slow ones

def test_a_caller_that_stops_is_cut_and_one_that_is_only_slow_is_not(dock, link):
    dock.waits = {"stalled": 1.0, "headers_time": 1.0}
    dock.restart()
    data = NOISE * 24
    dock.put("file", data)
    began = time.monotonic()
    slow, stopped = link(dock.url, small=True).ask("GET", "/v1/file?key=file"), link(dock.url, small=True)
    stopped.ask("GET", "/v1/file?key=file").read(100)
    sending = link(dock.url).ask("PUT", "/v1/file?key=sent", "Content-Length: 12")
    half = link(dock.url).ask("PUT", "/v1/file?key=half", "Content-Length: 12", body=b"abc")
    silent, unfinished = link(dock.url), link(dock.url).say("GET / HTTP/1.1\r\nA: ")
    found = bytearray()
    for byte in b"twelve bytes":  # each stops for less than the limit, and takes many times the limit in all
        sending.say(bytes([byte]))
        for _ in range(4):
            found += slow.read(16 << 10)
            time.sleep(0.1)
    assert time.monotonic() - began > 4
    assert sending.answer()[0] == 200 and dock.get("sent").content == b"twelve bytes"
    while len(found) < found.index(b"\r\n\r\n") + 4 + len(data):
        found += slow.read(1 << 20)
    assert found.endswith(data)
    for one in (half, silent, unfinished):
        assert one.rest() == b""
    assert len(stopped.rest()) < len(data) - MIB
    assert dock.get("half").status_code == 404
    until(lambda: not list(dock.folder.iterdir()))


def test_a_refused_body_that_never_ends_does_not_keep_the_dock(dock, link, monkeypatch):
    monkeypatch.setattr("dock.controllers.http.requests.DROPPED", 4 * MIB)
    monkeypatch.setattr("dock.controllers.http.requests.DROPPING", 1.0)
    with link(dock.url) as one:  # as fast as it can
        one.ask("PUT", "/v1/file?key=a", "Transfer-Encoding: chunked", token=None)
        with pytest.raises(ConnectionError):
            for _ in range(200):
                one.say(b"100000\r\n", NOISE, b"\r\n")
    with link(dock.url) as one:  # a byte at a time
        one.ask("PUT", "/v1/file?key=a", "Content-Length: 1000000", token=None)
        began = time.monotonic()
        with pytest.raises(ConnectionError):
            while time.monotonic() - began < 20:
                one.say(b"x")
                time.sleep(0.05)
    with link(dock.url) as one:  # and an honest one gets its answer
        status, _, body = one.ask("PUT", "/v1/file?key=a", "Content-Length: 1048576", body=NOISE, token=None).answer()
        assert status == 401 and json.loads(body)["code"] == "unauthorized"


def test_the_body_of_a_request_already_answered_ends_or_is_cut(dock, link):
    """No route reads it: only the connection sees it come."""
    ask = "GET", "/v1/health", "Transfer-Encoding: chunked"
    with link(dock.url) as one:
        one.ask(*ask).say(b"1\r\nx\r\n")
        assert one.answer()[0] == 204
        with pytest.raises(ConnectionError):
            for _ in range(200):
                one.say(b"100000\r\n", NOISE, b"\r\n")
    dock.waits = {"headers_time": 1}
    dock.restart()
    with link(dock.url) as one:
        assert one.ask(*ask).say(b"1\r\nx\r\n").answer()[0] == 204
        began = time.monotonic()
        with pytest.raises(ConnectionError):
            while time.monotonic() - began < 20:
                one.say(b"1\r\nx\r\n")
                time.sleep(0.05)
    with link(dock.url) as one:  # one that ends leaves the connection to the next request
        assert one.ask(*ask, body=b"1\r\nx\r\n0\r\n\r\n").answer()[0] == 204
        assert one.ask("GET", "/v1/health").answer()[0] == 204


@pytest.mark.parametrize("said", [
    b"GET /v1/health HTTP/1.1\r\nHost: dock\r\nX: ",
    b"GET /v1/file?key=",
    b"PUT /v1/file?key=a HTTP/1.1\r\nHost: dock\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\nTrailer: ",
    b"PUT /v1/file?key=a HTTP/1.1\r\nHost: dock\r\nTransfer-Encoding: chunked\r\n\r\n1;more=",
], ids=["a header", "a first line", "a trailer", "what follows a chunk's length"])
def test_headers_without_end_are_refused_and_take_no_memory(program, link, said):
    program.start()
    before = program.memory()
    with link(program.url) as one:
        one.say(said)
        answered = b""
        try:
            for _ in range(200):
                one.say(b"a" * MIB)
        except ConnectionError:
            pass
        answered = one.rest()
    assert program.memory(most=True) - before < 20 * MIB
    if answered:
        assert answered.startswith((b"HTTP/1.1 431 ", b"HTTP/1.1 401 "))  # no token came with a body that did end
    assert httpx.get(f"{program.url}/v1/health").status_code == 204


def test_headers_past_their_limits_are_refused_and_the_most_allowed_are_taken(dock, link):
    for headers, status in (([f"H{n}: {'x' * 600}" for n in range(90)], 204), ([f"H{n}: {'x' * 1500}" for n in range(90)], 431),
                            ([f"H{n}: x" for n in range(97)], 204), ([f"H{n}: x" for n in range(150)], 431)):
        with link(dock.url) as one:
            found, said, _ = one.ask("GET", "/v1/health", *headers, token=None).answer()
            assert found == status and (found == 204 or said["connection"] == "close")


# Memory

def stopped_readers(program, link, paths, count):
    """The memory that many callers cost who ask and never read, once the service waits for them all."""
    before = program.memory()
    links = [link(program.url, small=True).ask("GET", path, *headers) for n in range(count)
             for path, *headers in [paths[n % len(paths)]]]
    for one in links:
        one.read(100)  # its answer began
    settled = [0]

    def still():
        settled.append(program.memory())
        time.sleep(0.2)
        return abs(settled[-1] - settled[-2]) < MIB // 4
    until(still, 60)
    return links, program.memory(most=True) - before


ROUTES = [("/v1/file?key=big",), ("/v1/file?key=big", "Accept-Encoding: zstd"), ("/v1/file?key=text",),
          ("/v1/file?key=big", "Range: bytes=5-"), ("/v1/file?key=text", "Range: bytes=5-"), ("/v1/results/s/f",),
          ("/v1/results/s/f", "Accept-Encoding: zstd"), ("/v1/runs/r/files/log",), ("/v1/record?key=record",),
          ("/v1/record?key=record", "Accept-Encoding: zstd")]


def test_callers_that_do_not_read_cost_little_whatever_they_ask(program, link):
    program.start()
    chosen = random.Random(1)
    words = [chosen.randbytes(3).hex() for _ in range(3000)]
    text = " ".join(chosen.choices(words, k=2_500_000)).encode()
    with program.client() as client:
        assert client.put("/v1/file?key=big", content=noise(40)).status_code == 200
        assert client.put("/v1/file?key=text", content=text).status_code == 200
        assert client.put("/v1/results/s/f", content=noise(40)).status_code == 200
        assert client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=text).status_code == 204
        record = {"files": [chosen.randbytes(32).hex() for _ in range(300_000)]}
        assert client.put("/v1/record?key=record", json=record).status_code == 200
        for path, *headers in ROUTES:  # what the first one costs once is not theirs
            client.get(path, headers=dict(header.split(": ") for header in headers))
        links, taken = stopped_readers(program, link, ROUTES, 100)
        assert taken < 100 * 3 * MIB + 64 * MIB  # it was 32 MiB each
        assert client.get("/v1/record?key=record").json()["files"] == record["files"]
        for one in links:
            one.socket.close()
        assert client.get("/v1/file?key=text").content == text


def test_a_log_that_shrinks_a_thousand_times_is_not_held_whole(program):
    program.start()
    with program.client() as client:
        sent = client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=(b"\n" * MIB for _ in range(600)))
        assert sent.status_code == 204
        before = program.memory()
        for _ in range(2):
            with client.stream("GET", "/v1/runs/r/files/log") as answer:
                assert sum(map(len, answer.iter_bytes())) == 600 * MIB
        assert client.post("/v1/runs/r/files/log/lines?writer=w&sequence=2", content=b"x\n").status_code == 204
        assert client.post("/v1/runs/r/end").status_code == 204
        assert program.memory(most=True) - before < 80 * MIB
    program.kill()
    program.start()
    with program.client() as client:
        assert client.get("/v1/runs/r/files/log", params={"cursor": str(600 * MIB)}).content == b"x\n"
        assert program.memory(most=True) < 250 * MIB


def test_short_answers_do_not_wait_for_one_another(dock):
    """The system would hold each back some 40 ms."""
    dock.put("a", b"x")
    began = time.monotonic()
    for _ in range(100):
        assert dock.get("a").content == b"x"
    assert time.monotonic() - began < 2.5


def test_a_dock_of_a_bucket_counts_what_slow_readers_hold(bucket, monkeypatch):
    """Readers that take a few parts then stop leave them; others get theirs all the same; once back, they go on."""
    from dock import transfers
    from dock.services.stored import Stored
    from dock.transfers import Transfers

    class Counted:
        def __init__(self):
            self.lock, self.most = threading.Lock(), 0

        def held(self, carried):
            waits = sum(len(part.future.result()) for reader in carried.readers for part in list(reader.held)
                        if part.future is not None and part.future.done())
            self.most = max(self.most, waits)
            return waits

    monkeypatch.setattr(transfers, "AWAY", 0.2)
    monkeypatch.setattr(transfers, "LARGEST", 4 * MIB)
    carried = Transfers(4, settle=0.0)
    monkeypatch.setattr(transfers, "_made", {"downloads": carried})
    data = b"".join(noise(40))
    kind = Bucket(bucket, "wic-test", "p")
    kind.write("file", data)
    readers = [Stored(kind, "file").pieces() for _ in range(20)]
    begun = [b"".join(next(reader) for _ in range(6)) for reader in readers]
    counted = Counted()
    time.sleep(0.3)
    asked, real = [], kind.read
    kind.read = lambda name, start=0, length=None: asked.append(length) or real(name, start, length)
    assert b"".join(Stored(kind, "file").pieces()) == data  # one more, while the others are away
    kind.read = real
    assert len(asked) < 25  # what they left goes for it, which gets large parts and not 40 of 1 MiB
    assert counted.held(carried) <= 4 * 4 * MIB + 20 * MIB
    for start, reader in zip(begun, readers):
        assert start + b"".join(reader) == data
    until(lambda: not carried.started)


def test_no_open_file_is_left_behind(program, link):
    if not Path("/proc").exists():
        pytest.skip("only Linux says which files a program holds")
    program.start()
    with program.client() as client:
        client.put("/v1/file?key=big", content=noise(20))
        client.put("/v1/results/s/f", content=noise(5))

        def held():
            return len(os.listdir(f"/proc/{program.worker}/fd"))
        before = held()
        for n in range(60):
            with link(program.url, small=True) as one:
                one.ask("GET", ["/v1/file?key=big", "/v1/results/s/f", "/v1/runs/none/files/x"][n % 3]).read(100)
            with link(program.url) as one:
                one.ask("PUT", "/v1/file?key=other", "Content-Length: 5", body=b"ab")
        until(lambda: held() <= before + 2)
        assert not list((program.folder / "dock" / ".local" / "incoming").iterdir())
        assert not re.search("Traceback", program.log.read_text())
