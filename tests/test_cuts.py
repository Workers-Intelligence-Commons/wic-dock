"""The program stopped at every step that writes, a disk that is full, and the order things reach the disk in."""

import contextlib
import hashlib
import json
import random
import resource
import shutil
import signal
import threading

import httpx
import pytest

from dock.kinds import Folder

TEXT, NOISE = b"a line that shrinks\n" * 3000, random.Random(3).randbytes(70_000)

# The program, killed as it is about to change the disk for the nth time once the file `armed` is there.
KILLED = """
import os, signal
left, armed = {n}, {armed!r}
def killed(real):
    def change(*args, **how):
        global left
        if os.path.exists(armed):
            left -= 1
            if left < 0:
                os.kill(os.getpid(), signal.SIGKILL)
        return real(*args, **how)
    return change
for name in ("replace", "rename", "unlink", "mkdir", "rmdir", "fsync", "ftruncate", "truncate"):
    setattr(os, name, killed(getattr(os, name)))
from dock_app import entry; entry()
"""


def steps():
    """(what to ask, what it changes: {key: the bytes it has then, None for none}), in order."""
    def put(key, data):
        return lambda client: client.put("/v1/file", params={"key": key}, content=data), {key: data}

    def delete(key):
        return lambda client: client.delete("/v1/file", params={"key": key}), {key: None}

    return [put("a", TEXT), put("a", NOISE), put("a/b", TEXT), put("a/b/c/d", NOISE), delete("a/b"), put("x/y/z", b""),
            put("x", NOISE), delete("x/y/z"), put("x/y", TEXT), delete("a/b/c/d"), delete("a"), put("a.zst", NOISE),
            put("a", TEXT)]


def kill_at(program, n) -> bool:
    """Run the steps with a kill at the nth change; whether it came."""
    shutil.rmtree(program.folder / "dock")
    (program.folder / "dock").mkdir()
    armed = program.folder / "armed"
    armed.unlink(missing_ok=True)
    program.start(code=KILLED.format(n=n, armed=str(armed)))
    armed.touch()
    held, cut = {}, None
    with program.client() as client:
        for ask, change in steps():
            try:
                assert ask(client).is_success
            except httpx.TransportError:
                cut = change
                break
            held |= change
        else:  # lines of a run, then its end
            for number in range(1, 4):
                try:
                    assert client.post(f"/v1/runs/r/files/log/lines?writer=w&sequence={number}",
                                       content=b"line %d\n" % number).is_success
                except httpx.TransportError:
                    cut = {}
                    break
            else:
                number = 4
                with contextlib.suppress(httpx.TransportError):
                    assert client.post("/v1/runs/r/end").is_success
                    program.process.poll()
    died = program.process.poll() is not None or cut is not None
    if died:
        assert program.process.wait(10) == -signal.SIGKILL
    else:
        program.kill()
    armed.unlink()
    program.start()
    with program.client() as client:
        keys = {one["key"] for one in client.get("/v1/files", params={"prefix": ""}).json()["files"]
                if not one["key"].startswith("runs/")}
        found = {key: client.get("/v1/file", params={"key": key}).content for key in keys}
        wanted = {key: data for key, data in held.items() if data is not None}
        after = {key: data for key, data in (held | (cut or {})).items() if data is not None}
        assert found in (wanted, after), f"killed at change {n}"
        if cut is None or not cut:  # it came to the lines
            text = client.get("/v1/runs/r/files/log")
            lines = text.content if text.status_code == 200 else b""
            for again in range(number, 4):  # the writer sends again what was not answered
                assert client.post(f"/v1/runs/r/files/log/lines?writer=w&sequence={again}",
                                   content=b"line %d\n" % again).is_success
            assert client.get("/v1/runs/r/files/log").content == b"line 1\nline 2\nline 3\n"
            assert lines == b"".join(b"line %d\n" % one for one in range(1, lines.count(b"\n") + 1))
        for key, data in after.items():  # and it can go on from there
            assert client.put("/v1/file", params={"key": key}, content=data).is_success
            assert client.get("/v1/file", params={"key": key}).content == data
    left = [path for path in (program.folder / "dock").rglob("*") if path.is_file() and (
        path.name.startswith(".partial-") or ".local/incoming/" in path.as_posix() or ".local/moved/" in path.as_posix())]
    assert left == []
    program.kill()
    return died


@pytest.mark.parametrize("first", range(4))
def test_a_kill_at_some_changes_of_the_disk_loses_nothing_that_was_answered(program, first):
    for n in range(first * 5 + 1, 125, 29):
        kill_at(program, n)


@pytest.mark.long
@pytest.mark.parametrize("first", range(8))
def test_a_kill_at_any_change_of_the_disk_loses_nothing_that_was_answered(program, first):
    n = first
    while kill_at(program, n):
        n += 8
    assert n > 60  # the steps do change the disk that often


@pytest.mark.parametrize("old", [False, True], ids=["an empty one", "an old one"])
def test_a_kill_while_it_starts_on_a_store_leaves_nothing_to_the_next_start(program, old):
    import zipfile

    from tests.test_old_docks import HERE

    dock, armed = program.folder / "dock", program.folder / "armed"
    armed.touch()
    given = json.loads((HERE / "before-split.json").read_text())["folder"]["files"] if old else {}
    for n in range(1000):
        shutil.rmtree(dock)
        dock.mkdir()
        if old:
            with zipfile.ZipFile(HERE / "before-split-folder.zip") as packed:
                packed.extractall(dock)
        try:
            program.start(code=KILLED.format(n=n, armed=str(armed)))
        except AssertionError:
            ended = False
        else:
            program.kill()
            ended = True
        program.start()
        with program.client() as client:
            found = client.get("/v1/files", params={"prefix": "archives/"}).json()["files"]
            assert [one["key"] for one in found] == sorted(key for key in given if key.startswith("archives/"))
        program.kill()
        assert not list(dock.glob(".partial-*")) and not list((dock / ".local" / "incoming").iterdir())
        if ended:  # it now starts without a kill
            break
    assert ended and n > 1


def test_what_is_answered_is_on_the_disk_names_included(tmp_path, monkeypatch):
    """A power cut takes what was not synced. So a file is synced before it has its name, and its folder, with every
    folder made for it, after."""
    import os

    (tmp_path / "dock").mkdir()
    folder, done, known = Folder(tmp_path / "dock"), [], set()
    fsync, replace, mkdir = os.fsync, os.replace, os.mkdir

    def synced(fd):
        done.append(("sync", os.readlink(f"/proc/self/fd/{fd}")))
        known.add(os.fstat(fd).st_ino)
        fsync(fd)

    def replaced(source, target, **how):
        assert os.stat(source).st_ino in known, "a name for bytes that may not be there"
        done.append(("name", str(target)))
        replace(source, target, **how)

    def made(path, *args, **how):
        mkdir(path, *args, **how)
        done.append(("name", str(path)))

    monkeypatch.setattr(os, "fsync", synced)
    monkeypatch.setattr(os, "replace", replaced)
    monkeypatch.setattr(os, "mkdir", made)
    for key, data in (("a/b/c", b"x"), ("a/b/c", b"y"), ("a/b/c/d/e", b"z"), ("f", b"")):
        done.clear()
        folder.write(key, data)
        for at, (what, path) in enumerate(done):
            if what == "name" and ".local" not in path:
                assert ("sync", os.path.dirname(path)) in done[at:], f"{path} is a name a power cut would take"
        assert folder.read(key)[0] == data
    assert folder.read("a/b/c")[0] == b"y"
    folder.write("g/h/i", b"x")
    for key in ("a/b/c/d/e", "a/b/c", "g/h/i"):
        before = {path for path in (tmp_path / "dock").rglob("*")}
        done.clear()
        folder.delete(key)
        gone = {path for path in before if not path.exists()}
        assert gone
        for path in gone:
            if path.parent.exists():
                assert ("sync", str(path.parent)) in done, f"a power cut would bring {key} back"


def test_a_full_disk_refuses_the_write_and_keeps_the_rest(program):
    """The system refuses a file past a size to this program alone, as a full disk does in the middle of one."""
    large = random.Random(4).randbytes(4 << 20)
    program.start(limits=[(resource.RLIMIT_FSIZE, 3 << 20)])
    with program.client() as client:
        assert client.put("/v1/file?key=a", content=NOISE).is_success
        for ask in (lambda: client.put("/v1/file?key=a", content=large),
                    lambda: client.put("/v1/file?key=a/b", content=large),
                    lambda: client.put("/v1/results/s/f", content=large),
                    lambda: client.put("/v1/runs/r/files/f", content=large),
                    lambda: client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=large + b"\n"),
                    lambda: client.put("/v1/record?key=r", json={"a": random.Random(1).randbytes(4 << 20).hex()})):
            answer = ask()
            assert (answer.status_code, answer.json()["code"]) == (503, "unavailable")
        assert client.get("/v1/file?key=a").content == NOISE
        assert [one["key"] for one in client.get("/v1/files", params={"prefix": ""}).json()["files"]] == ["a"]
        assert client.put("/v1/file?key=b", content=NOISE).is_success
        assert client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=b"x\n").is_success
    assert not list((program.folder / "dock" / ".local" / "incoming").iterdir())
    assert not list((program.folder / "dock").glob(".partial-*"))


@pytest.mark.parametrize("size", [3 << 20, 40 << 20])
def test_a_file_replaced_while_it_is_read_never_gives_a_mix(dock, link, size):
    """The reader gets the old one whole, or a cut answer: never the end of another file."""
    old, new = random.Random(1).randbytes(size), random.Random(2).randbytes(size)
    dock.put("file", old)
    for replace in (lambda: dock.put("file", new), lambda: dock.client.delete("/v1/file", params={"key": "file"})):
        with link(dock.url, small=True) as one:
            before = dock.get("file").content
            one.ask("GET", "/v1/file?key=file", "Connection: close")
            begun = one.read(1000)
            assert replace().is_success
            _, _, body = (begun + one.rest()).partition(b"\r\n\r\n")
            assert before.startswith(body)
    assert dock.get("file").status_code == 404


def test_a_stop_lets_an_upload_end_and_a_second_one_ends_it(program, link):
    program.start()
    with link(program.url) as one:
        one.ask("PUT", "/v1/file?key=a", "Content-Length: 4", "Expect: 100-continue")
        assert one.read(200).startswith(b"HTTP/1.1 100 ")
        one.say(b"ab")
        program.process.terminate()
        said = threading.Event()
        threading.Timer(0.5, said.set).start()
        said.wait()
        status, _, body = one.say(b"cd").answer()
        assert status == 200 and json.loads(body)["sha256"] == hashlib.sha256(b"abcd").hexdigest()
    assert program.process.wait(10) == 0
    program.start()
    with program.client() as client:
        assert client.get("/v1/file?key=a").content == b"abcd"
