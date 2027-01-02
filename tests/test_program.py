"""`dock serve`: what it needs to start, who may write, and what it never says."""

import hashlib
import signal
import subprocess
import sys
import time

import httpx
import pytest

from dock.domain.errors import DockSettingError
from dock.services.callers import read_tokens
from tests.conftest import until

SERVE = [sys.executable, "-c", "from dock.controllers.cli import entry; entry()", "serve", "--port", "0"]


def refusal(program, **settings):
    ended = subprocess.run(SERVE, capture_output=True, text=True, timeout=60, cwd=program.folder,
                           env=program.settings(**settings))
    assert ended.returncode == 1, ended.stderr
    return ended.stderr


@pytest.mark.parametrize("settings, says", [
    ({"DOCK_STORE": ""}, "DOCK_STORE is not set"),
    ({"DOCK_STORE": "/a/path"}, "DOCK_STORE is file:///path or s3://bucket/prefix"),
    ({"DOCK_STORE": "file:///nowhere/at/all"}, "does not exist"),
    ({"DOCK_STORE": "s3://bucket/p", "DOCK_ACCESS_KEY_ID": "of-the-old-name"},
     "DOCK_STORE_ACCESS_KEY_ID and DOCK_STORE_SECRET_ACCESS_KEY"),
    ({"DOCK_TOKENS": ""}, "set one of DOCK_CALLERS and DOCK_TOKENS"),
    ({"DOCK_CALLERS": f"tests {'0' * 64}"}, "set one of DOCK_CALLERS and DOCK_TOKENS"),
    ({"DOCK_TOKENS": "", "DOCK_CALLERS": f"tests {'0' * 64},a-secret"}, "DOCK_CALLERS, caller 2: not a name"),
    ({"DOCK_MAX_REQUESTS": "0"}, "DOCK_MAX_REQUESTS is a whole number above 0"),
    ({"DOCK_MAX_FILE_BYTES": "1 GB"}, "DOCK_MAX_FILE_BYTES is a whole number above 0"),
    ({"DOCK_MAX_RECORD_BYTES": "-1"}, "DOCK_MAX_RECORD_BYTES is a whole number above 0"),
    ({"DOCK_STALL_SECONDS": "x"}, "DOCK_STALL_SECONDS is a whole number above 0"),
    ({"DOCK_TOKENS": "/nowhere/tokens"}, "cannot be read"),
    ({"DOCK_STORE": "s3://bucket/p", "DOCK_STORE_ACCESS_KEY_ID": "k", "DOCK_STORE_SECRET_ACCESS_KEY": "s",
      "DOCK_STORE_ENDPOINT_URL": "http://127.0.0.1:9"}, "the store s3://bucket/p cannot be used with these settings"),
], ids=["no store", "a path", "no folder", "no keys", "no tokens", "tokens twice", "a caller that is not one",
        "no request at once", "bytes in words", "bytes below 0", "no number of seconds", "no tokens file",
        "a bucket that does not answer"])
def test_it_says_what_it_needs_to_start(program, settings, says):
    said = refusal(program, **settings)
    assert says in said and "Traceback" not in said


def test_a_store_is_served_by_one_service_at_a_time_and_a_dead_one_leaves_it(program):
    program.start()
    assert "another dock service" in refusal(program)
    program.kill()
    program.start()


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT])
def test_it_stops_when_asked(program, stop):
    program.start().process.send_signal(stop)
    program.process.wait(30)
    assert "Traceback" not in program.log.read_text()


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT])
def test_it_stops_when_asked_before_it_serves(program, stop):
    """Asked in the middle of its start, and with SIGINT ignored, as a shell has it for what it starts in the
    background."""
    program.start_asked(f"import signal; signal.signal(signal.SIGINT, signal.SIG_IGN)\n"
                        f"import dock.services.store as s, os; real = s.Store.open\n"
                        f"def opened(self): real(self); os.kill(os.getppid(), {int(stop)})\n"
                        f"s.Store.open = opened\n")
    assert program.process.wait(20) == 0 and "Traceback" not in program.log.read_text(), program.log.read_text()
    program.start()  # and the store is free


@pytest.mark.parametrize("ask", [("PUT", "/v1/file?key=half", "Content-Length: 10"), ("GET", "/v1/file?key=large")],
                         ids=["one that stopped sending", "one that stopped reading"])
def test_a_request_that_does_not_end_only_delays_the_stop(program, link, ask):
    """The service then leaves its store as at any stop: on a bucket, the next one would wait for it otherwise."""
    program.start(first="import dock.controllers.serving as s; s.LAST = 1\nimport dock.services.store as t, sys\n"
                        "real = t.Store.close\n"
                        "def close(self): real(self); print('the store was left', file=sys.stderr, flush=True)\n"
                        "t.Store.close = close\n")
    with program.client() as client:
        assert client.put("/v1/file?key=large", content=bytes(64 << 20)).is_success
    with link(program.url, small=True) as one:
        one.ask(*ask, body=b"abc" if ask[0] == "PUT" else b"")
        time.sleep(0.5)
        began = time.monotonic()
        program.process.send_signal(signal.SIGTERM)
        assert program.process.wait(20) == 0 and 1 <= time.monotonic() - began < 6
    said = program.log.read_text()
    assert "the store was left" in said and "Traceback" not in said


def test_a_service_killed_leaves_nothing_that_answers(program):
    """The process that answers ends with the one that was started, which is all a supervisor sees."""
    url = program.start().url
    program.process.kill()
    program.process.wait(10)
    until(lambda: refused(url), 5)
    program.start()


def refused(url) -> bool:
    try:
        httpx.get(f"{url}/v1/health", timeout=1)
    except httpx.TransportError:
        return True
    return False


def test_two_services_never_share_a_port(program, program_of):
    """Each would get a part of the requests, as if files came and went."""
    port = int(program.start().url.rpartition(":")[2])
    with pytest.raises(AssertionError, match="Address already in use"):
        program_of("other").start(port=port)


def test_it_answers_unavailable_once_its_folder_is_gone(program):
    url = program.start().url
    assert httpx.get(f"{url}/v1/health").status_code == 204
    (program.folder / "dock").rename(program.folder / "gone")
    for path in ("/v1/health", "/v1/files?prefix=", "/v1/runs", "/v1/file?key=a"):
        answer = httpx.get(url + path)
        assert (answer.status_code, answer.json()["code"]) == (503, "unavailable")


def test_only_a_known_token_writes_and_none_is_ever_said(program, token):
    url = program.start().url
    for sent in (None, "Bearer", "Bearer not-a-token", f"Basic {token}", f"Bearer {token}x",
                 f"Bearer {hashlib.sha256(token.encode()).hexdigest()}"):
        answer = httpx.put(f"{url}/v1/file?key=a", content=b"data", headers={"Authorization": sent} if sent else {})
        assert answer.status_code == 401 and answer.headers["www-authenticate"] == "Bearer"
    assert httpx.put(f"{url}/v1/file?key=a", content=b"data",
                     headers={"Authorization": f"Bearer {token}"}).status_code == 200
    assert httpx.get(f"{url}/v1/files?prefix=").json()["files"][0]["key"] == "a"
    said = program.log.read_text()
    assert "tests: PUT /v1/file?key=a" in said and token not in said and "not-a-token" not in said


def test_a_bad_line_of_the_tokens_file_is_named_by_its_number_alone(tmp_path):
    good = hashlib.sha256(b"one").hexdigest()
    file = tmp_path / "tokens"
    file.write_text(f"# who writes\n\nfreight {good}\n", encoding="utf-8")
    assert read_tokens(file) == {good: "freight"}
    for bad in ("wpt the-token-itself", "the-token-itself", f"freight {hashlib.sha256(b'two').hexdigest()}",
                f"wpt {good}"):
        file.write_text(f"freight {good}\n{bad}\n", encoding="utf-8")
        with pytest.raises(DockSettingError, match="line 2") as refused:
            read_tokens(file)
        assert "the-token-itself" not in str(refused.value)
