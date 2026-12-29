"""Callers that send what no client library would, and those with no right to write."""

import json
import random
import re

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

GO_ON = settings(max_examples=60, deadline=None, database=None, suppress_health_check=list(HealthCheck))
WRITES = [("PUT", "/v1/file?key=a"), ("DELETE", "/v1/file?key=a"), ("PUT", "/v1/record?key=a"),
          ("PUT", f"/v1/contents/{'0' * 64}"), ("PUT", "/v1/results/s/f"), ("PUT", "/v1/runs/r/files/f"),
          ("POST", "/v1/runs/r/files/f/lines?writer=w&sequence=1"), ("POST", "/v1/runs/r/end")]


def test_only_a_token_of_the_list_writes_and_every_route_that_writes_asks_for_it(dock, token):
    dock.put("a", b"kept")
    for sent in (None, "", "Bearer", "Bearer wrong", f"Basic {token}", token, f"Bearer {token}x", f"Bearer x{token}",
                 f"Bearer {token[:-1]}", f"Bearer {token} {token}", "Bearer " + "x" * 5000, b"Bearer \xff\xfe"):
        headers = {} if sent is None else {"Authorization": sent}
        for method, path in WRITES:
            answer = dock.anyone.request(method, path, headers=headers, content=b"{}" if method != "DELETE" else None)
            assert (answer.status_code, answer.json()["code"]) == (401, "unauthorized"), (sent, path)
            assert answer.headers["www-authenticate"] == "Bearer"
            assert token not in answer.text
    assert dock.get("a").content == b"kept"
    assert [one["key"] for one in dock.anyone.get("/v1/files", params={"prefix": ""}).json()["files"]] == ["a"]
    assert dock.anyone.get("/v1/runs").json() == []


def test_a_token_taken_off_the_list_no_longer_writes_after_a_restart(program, token):
    program.start()
    with program.client() as client:
        assert client.put("/v1/file?key=a", content=b"x").status_code == 200
    program.kill()
    (program.folder / "tokens").write_text("# nobody\n", encoding="utf-8")
    program.start()
    with program.client() as client:
        assert client.put("/v1/file?key=a", content=b"y").status_code == 401
        assert client.get("/v1/file?key=a").content == b"x"
    assert token not in program.log.read_text()


def answers(data) -> list[int]:
    return [int(one) for one in re.findall(rb"HTTP/1\.1 (\d{3}) ", data)]


@pytest.mark.parametrize("lines", [
    ["Content-Length: 3", "Transfer-Encoding: chunked"], ["Transfer-Encoding: chunked", "Content-Length: 3"],
    ["Content-Length: 3", "Content-Length: 30"], ["Content-Length: 3, 30"], ["Content-Length: +3"], ["Content-Length: -3"],
    ["Content-Length: 0x3"], ["Content-Length: 3 3"], ["Content-Length: 99999999999999999999999999"],
    ["Transfer-Encoding: xchunked"], ["Transfer-Encoding: chunked, identity"], ["Transfer-Encoding : chunked"],
    ["Transfer-Encoding:\x0bchunked"], [" Content-Length: 3"], ["Content-Length\t: 3"], ["X: a\rb"], ["X\x00: a"], ["X: a\x00b"]])
def test_a_request_whose_length_can_be_read_two_ways_hides_no_other(dock, link, lines):
    """What follows such a request is never taken as a request: a server in front may have read it as a body."""
    hidden = b"PUT /v1/file?key=smuggled HTTP/1.1\r\nHost: dock\r\nAuthorization: Bearer a-token-of-the-tests\r\n" \
             b"Content-Length: 1\r\n\r\nx"
    with link(dock.url) as one:
        one.ask("PUT", "/v1/file?key=a", *lines, body=b"0\r\n\r\n" + hidden)
        one.socket.shutdown(1)
        found = one.rest()
    assert answers(found)[:1] in ([400], []) or answers(found) == [answers(found)[0]], found
    assert dock.get("smuggled").status_code == 404
    assert dock.anyone.get("/v1/health").status_code == 204


@pytest.mark.parametrize("said", [
    b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03", b"GET\r\n\r\n", b"GET /v1/health\r\n\r\n", b"GET /v1/health HTTP/9.9\r\n\r\n",
    b"\x00" * 100, b"GET /v1/health HTTP/1.1\r\nno colon\r\n\r\n", b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
    b"PUT /v1/file?key=a HTTP/1.1\r\nHost: d\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n"])
def test_bytes_that_are_no_request_get_a_problem_or_nothing(dock, link, said):
    with link(dock.url) as one:
        one.say(said)
        one.socket.shutdown(1)
        found = one.rest()
    if found:
        head, _, body = found.partition(b"\r\n\r\n")
        assert answers(found)[0] in (400, 401) and b"application/problem+json" in head
        assert json.loads(body)["code"] in ("invalid", "unauthorized")
    assert dock.anyone.get("/v1/health").status_code == 204


@pytest.mark.parametrize("first_line", ["GET /v1/health", "PUT /v1/file?key=a", "GET /v1/health HTTP/2.0"])
def test_a_request_of_another_http_is_refused(dock, link, first_line):
    """One that names no version is of HTTP/0.9. It was answered as any other when its caller stayed to listen."""
    with link(dock.url) as one:
        status, headers, body = one.say(f"{first_line}\r\n\r\n").answer()
        assert (status, json.loads(body)["code"]) == (400, "invalid")
        assert one.rest() == b""


def test_a_bad_request_after_a_good_one_does_not_reach_into_its_answer(dock, link):
    data = random.Random(1).randbytes(8 << 20)
    dock.put("file", data)
    with link(dock.url, small=True) as one:
        one.ask("GET", "/v1/file?key=file").read(100)
        one.say(b"\x00nonsense\r\n\r\n")
        found = one.rest()
    assert b"application/problem+json" not in found


@given(st.binary(max_size=200))
@GO_ON
def test_any_bytes_leave_the_dock_standing(dock, link, data):
    for start in (b"", b"GET /v1/file?key=", b"GET /v1/health HTTP/1.1\r\n",
                  b"PUT /v1/file?key=a HTTP/1.1\r\nHost: d\r\nTransfer-Encoding: chunked\r\n\r\n"):
        with link(dock.url) as one:
            one.say(start, data)
            one.socket.shutdown(1)
            assert all(status < 500 for status in answers(one.rest()))
    assert dock.anyone.get("/v1/health").status_code == 204


@given(st.sampled_from(["/v1/file", "/v1/files", "/v1/folders", "/v1/record", "/v1/runs/r/files/f"]),
       st.dictionaries(st.sampled_from(["key", "prefix", "after", "limit", "cursor", "sha256"]), st.text(max_size=30)),
       st.dictionaries(st.sampled_from(["Range", "Accept-Encoding", "Accept"]),
                       st.text(st.characters(min_codepoint=33, max_codepoint=126), max_size=30)))
@GO_ON
def test_any_query_and_headers_are_answered_or_refused_as_described(dock, path, query, headers):
    dock.put("a", b"0123456789")
    answer = dock.anyone.get(path, params=query, headers=headers)
    assert answer.status_code in (200, 206, 400, 404, 416)
    if answer.status_code >= 400:
        assert answer.json()["code"] in ("invalid", "not_found", "range_not_satisfiable")


@given(st.binary(max_size=300) | st.recursive(
    st.none() | st.booleans() | st.floats() | st.integers() | st.text(max_size=5),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(max_size=5), inner, max_size=3), max_leaves=8)
    .map(lambda value: json.dumps(value).encode()))
@GO_ON
def test_any_body_as_a_record_is_stored_the_same_or_refused(dock, body):
    answer = dock.client.put("/v1/record?key=r", content=body)
    if answer.status_code == 200:
        given_back = dock.anyone.get("/v1/record?key=r").json()
        assert given_back.pop("check") and given_back == {name: value for name, value in json.loads(body).items()
                                                          if name != "check"}
    else:
        assert (answer.status_code, answer.json()["code"]) == (400, "invalid")


@pytest.mark.parametrize("body", [b'{"a":' * 100_000, b"[" * 1_000_000, b'{"a": ' + b"[" * 50_000 + b"]" * 50_000 + b"}",
                                  b'{"a": 1' + b"0" * 5000 + b"}", b'{"a": NaN}', b'{"a": 1e999}', b'{"a": "\\ud800"}',
                                  b'\xff\xfe{\x00}\x00', b'{"a": 1, "a": 2}', b'{"check": 5}', b""])
def test_a_record_made_to_break_its_reader_is_refused_or_kept(dock, body):
    answer = dock.client.put("/v1/record?key=r", content=body)
    assert answer.status_code in (200, 400), answer.text[:200]
    if answer.status_code == 200:
        assert dock.anyone.get("/v1/record?key=r").json() == answer.json()
    else:
        assert answer.json()["code"] == "invalid"


def test_a_body_sent_compressed_is_refused_and_not_stored(dock):
    from compression import gzip, zstd

    bomb = bytes(50 << 20)
    for name, data in (("gzip", gzip.compress(bomb)), ("zstd", zstd.compress(bomb)), ("br", b"x"), ("gzip, zstd", b"x")):
        for method, path in WRITES:
            if method == "PUT":
                answer = dock.client.request(method, path, content=data, headers={"Content-Encoding": name})
                assert (answer.status_code, answer.json()["code"]) == (400, "invalid")
    assert dock.get("a").status_code == 404
    assert dock.client.put("/v1/file?key=a", content=b"x", headers={"Content-Encoding": "identity"}).is_success


def test_a_method_or_path_the_dock_has_not_is_refused_whatever_its_body(dock, link):
    for method, path, status in (("POST", "/v1/file?key=a", 400), ("PATCH", "/v1/file?key=a", 400), ("PUT", "/v1/files", 400),
                                 ("GET", "/", 404), ("GET", "/v1", 404), ("GET", "/v1/file/", 404), ("GET", "//v1/file", 404),
                                 ("OPTIONS", "/v1/file", 400), ("TRACE", "/v1/health", 400), ("GET", "/v1/../v1/health", 404)):
        with link(dock.url) as one:
            found, headers, body = one.ask(method, path, "Content-Length: 100000", body=b"x" * 100_000).answer()
        assert found == status and headers["content-type"] == "application/problem+json", (method, path)
        assert json.loads(body)["code"] == ("invalid" if status == 400 else "not_found")
