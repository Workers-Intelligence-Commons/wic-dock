"""The dock command: find, fetch and put, asked of the service DOCK names."""

import hashlib
import io
import json
import sys
from importlib.metadata import version

import pytest

from dock_app import main
from tests.conftest import TOKEN


@pytest.fixture
def asked(dock, tmp_path, monkeypatch, token):
    monkeypatch.chdir(tmp_path)  # no .env of the checkout is read
    monkeypatch.setenv("DOCK", dock.url)
    monkeypatch.setenv("DOCK_TOKEN", token)
    return tmp_path


def test_a_file_put_is_found_and_fetched_back_checked(asked, capsys, monkeypatch):
    data = b"the fox " * 1_000_000
    (asked / "fox.txt").write_bytes(data)
    assert main(["put", "deliveries/k/files/fox.txt", str(asked / "fox.txt")]) == 0
    stored = json.loads(capsys.readouterr().out)
    assert stored == {"key": "deliveries/k/files/fox.txt", "sha256": hashlib.sha256(data).hexdigest(),
                      "bytes": len(data)}

    assert main(["find", "deliveries/k/"]) == 0
    [found] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert found["key"] == "deliveries/k/files/fox.txt" and found["bytes"] > 0

    assert main(["fetch", "deliveries/k/files/fox.txt", "--sha256", stored["sha256"], "--out",
                 str(asked / "back.txt")]) == 0
    assert (asked / "back.txt").read_bytes() == data
    for checked in ([], ["--sha256", stored["sha256"]]):
        with monkeypatch.context() as patched:
            out = io.TextIOWrapper(io.BytesIO())
            patched.setattr(sys, "stdout", out)
            assert main(["fetch", "deliveries/k/files/fox.txt", *checked]) == 0
            assert out.buffer.getvalue() == data


def test_a_fetch_refuses_a_missing_file_a_wrong_sha256_and_an_existing_out_file(asked, capsys):
    (asked / "a.txt").write_bytes(b"a")
    assert main(["put", "a", str(asked / "a.txt")]) == 0
    assert main(["fetch", "nothing-here"]) == 1
    assert "not_found" in capsys.readouterr().err
    assert main(["fetch", "a", "--sha256", "0" * 64, "--out", str(asked / "b.txt")]) == 1
    assert not (asked / "b.txt").exists() and capsys.readouterr().out == ""
    assert main(["fetch", "a", "--out", str(asked / "a.txt")]) == 1
    assert (asked / "a.txt").read_bytes() == b"a"


def test_a_file_that_does_not_fit_in_one_page_of_the_list_is_found(asked, dock, capsys, monkeypatch):
    for n in range(5):
        dock.put(f"k/{n}", b"x")
    real = dock.store.page
    monkeypatch.setattr(dock.store, "page", lambda prefix, after, limit: real(prefix, after, 2))
    assert main(["find", "k/"]) == 0
    assert [json.loads(line)["key"] for line in capsys.readouterr().out.splitlines()] == [f"k/{n}" for n in range(5)]


def test_the_command_says_what_to_set(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DOCK", raising=False)
    monkeypatch.delenv("DOCK_TOKEN", raising=False)
    assert main(["find", ""]) == 1
    assert "DOCK is not set" in capsys.readouterr().err
    for old in ("file:///home/me/dock", "s3://bucket/prefix", "/home/me/dock"):
        monkeypatch.setenv("DOCK", old)
        assert main(["find", ""]) == 1
        said = capsys.readouterr().err
        assert "http://" in said and "DOCK_STORE" in said
    monkeypatch.setenv("DOCK", "http://127.0.0.1:9")
    (tmp_path / "a").write_bytes(b"a")
    assert main(["put", "a", "a"]) == 1
    assert "DOCK_TOKEN is not set" in capsys.readouterr().err
    monkeypatch.setenv("DOCK_TOKEN", "sécret-token\n")
    assert main(["put", "a", "a"]) == 1
    said = capsys.readouterr().err
    assert "DOCK_TOKEN" in said and "cret" not in said


@pytest.mark.parametrize("address, sent", [("http://dock.example", False), ("http://10.0.0.7:8001", False), ("http://0.0.0.0:1", False),
                                           ("http://localhost.example", False), ("http://127.0.0.1.example", False),
                                           ("https://dock.example", True), ("http://127.0.0.9:1", True),
                                           ("http://[::1]:1", True), ("http://localhost:1", True)])
def test_a_token_leaves_this_machine_only_encrypted(asked, monkeypatch, capsys, address, sent):
    import httpx

    reached = []

    def ask(self, request, **_):
        reached.append((str(request.url), request.headers.get("authorization")))
        if request.url.path == "/v1/health":
            return httpx.Response(204, headers={"Service-Version": version("wic-dock")})
        raise httpx.ConnectError("not in this test")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", ask)
    monkeypatch.setenv("DOCK", address)
    (asked / "a").write_bytes(b"a")
    assert main(["put", "a", str(asked / "a")]) == 1
    assert bool(reached) == sent
    assert [token for _, token in reached if token] == [f"Bearer {TOKEN}"] * sent
    if not sent:
        assert "DOCK_TOKEN_IN_CLEAR" in capsys.readouterr().err
        monkeypatch.setenv("DOCK_TOKEN_IN_CLEAR", "yes")  # a VPN
        assert main(["put", "a", str(asked / "a")]) == 1 and reached


def test_a_token_goes_to_this_machine_past_any_proxy(asked, dock, monkeypatch):
    for name in ("http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    (asked / "a").write_bytes(b"a")
    assert main(["put", "a", str(asked / "a")]) == 0
    assert dock.get("a").content == b"a"


def test_an_answer_that_grows_a_great_deal_is_never_held_whole(tmp_path, monkeypatch):
    """A server that is no dock sends a few KiB that hold 300 MiB, as one frame."""
    import http.server
    import threading
    import tracemalloc
    from compression import zstd

    size = 300 << 20
    packer = zstd.ZstdCompressor()
    sent = b"".join([packer.compress(bytes(1 << 20)) for _ in range(size >> 20)]) + packer.flush()
    assert len(sent) < 1 << 20

    class Hostile(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Service-Version", version("wic-dock"))
            self.send_header("Content-Encoding", "zstd")
            self.send_header("Content-Length", str(len(sent)))
            self.end_headers()
            self.wfile.write(sent)

        def log_message(self, *_):
            pass

    with http.server.HTTPServer(("127.0.0.1", 0), Hostile) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("DOCK", f"http://127.0.0.1:{server.server_port}")
        tracemalloc.start()
        try:
            assert main(["fetch", "zeros", "--out", str(tmp_path / "zeros")]) == 0
            assert tracemalloc.get_traced_memory()[1] < 40 << 20
        finally:
            tracemalloc.stop()
            server.shutdown()
    assert (tmp_path / "zeros").stat().st_size == size


@pytest.mark.parametrize("theirs, agrees", [("same", True), ("same.7", True), ("9.0.0", False), ("0.99.0", False), (None, False)])
def test_a_service_of_another_version_is_asked_nothing(tmp_path, monkeypatch, capsys, theirs, agrees):
    """It is asked for its version once, without the token, and then only when they agree for what was wanted."""
    import http.server
    import threading

    ours = version("wic-dock")
    if theirs and theirs.startswith("same"):
        theirs = theirs.replace("same", ".".join(ours.split(".")[:2]) + ".0")
    asked = []

    class Service(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            asked.append((self.path.partition("?")[0], self.headers["Authorization"]))
            body = b"" if self.path == "/v1/health" else json.dumps({"files": [], "after": None if len(asked) > 2 else "a"}).encode()
            self.send_response(200)
            if theirs is not None:
                self.send_header("Service-Version", theirs)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self):
            asked.append((self.path, None))
            self.send_error(500)

        def log_message(self, *_):
            pass

    with http.server.HTTPServer(("127.0.0.1", 0), Service) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("DOCK", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("DOCK_TOKEN", TOKEN)
        (tmp_path / "a").write_bytes(b"a")
        try:
            assert main(["find", "a"]) == (0 if agrees else 1)
            assert asked == [("/v1/health", None)] + [("/v1/files", None)] * 2 * agrees
            if not agrees:
                assert main(["put", "a", "a"]) == main(["fetch", "a"]) == 1
                assert asked == [("/v1/health", None)] * 3
                said = capsys.readouterr().err
                assert "Traceback" not in said and (ours in said and theirs in said if theirs else "version" in said)
        finally:
            server.shutdown()


def test_the_help_and_a_wrong_command_line(capsys):
    for line, status in ((["--help"], 0), (["serve", "--help"], 0), ([], 2), (["what"], 2), (["put", "a"], 2)):
        with pytest.raises(SystemExit) as ended:
            main(line)
        assert ended.value.code == status
