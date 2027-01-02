"""The logs of runs, through the service."""

import random
import threading

import httpx
import pytest

from dock.services import runs

LOG = "/v1/runs/run-1/files/log.jsonl"


def add(client, writer, sequence, data, name=LOG):
    return client.post(f"{name}/lines", params={"writer": writer, "sequence": sequence}, content=data)


def read(client, name=LOG, **query):
    answer = client.get(name, params=query)
    assert answer.status_code == 200, answer.text
    return answer.content, answer.headers["next-cursor"]


@pytest.mark.parametrize("seed", range(4))
def test_whatever_happens_each_request_is_added_once_and_in_order(dock, monkeypatch, seed):
    """Requests sent again, a restart, a run ended and gone on with, parts merged meanwhile: the bytes only ever grow
    at their end, by what was added."""
    monkeypatch.setattr(runs, "MERGE", 4)
    chosen = random.Random(seed)
    wanted, last_writer, cursor, followed = b"", None, None, b""
    sent = {"w1": [], "w2": [], "w3": []}
    for _ in range(120):
        done = chosen.random()
        writer = chosen.choice(list(sent))
        if done < 0.6:
            data = b"".join(b'{"by": "%s", "n": %d}\n' % (writer.encode(), chosen.randrange(10 ** 6))
                            for _ in range(chosen.choice((0, 1, 1, 3, 200))))
            data = data[:-1] if chosen.random() < 0.2 else data  # its writer stopped in the middle of a line
            sent[writer].append(data)
            assert add(dock.client, writer, len(sent[writer]), data).status_code == 204
            if data:
                wanted += (b"\n" if wanted and not wanted.endswith(b"\n") and writer != last_writer else b"") + data
                last_writer = writer
        elif done < 0.8 and sent[writer]:
            again = chosen.randrange(len(sent[writer]))
            assert add(dock.client, writer, again + 1, sent[writer][again]).status_code == 204
        elif done < 0.85:
            assert add(dock.client, writer, len(sent[writer]) + 2, b"too soon\n").json()["code"] == "out_of_sequence"
        elif done < 0.9:
            assert dock.client.post("/v1/runs/run-1/end").status_code == 204
        elif done < 0.93:
            dock.restart()
        elif any(sent.values()):
            new, cursor = read(dock.anyone, **({} if cursor is None else {"cursor": cursor}))
            followed += new
            assert followed == wanted
            assert read(dock.anyone)[0] == wanted
    dock.client.post("/v1/runs/run-1/end")
    dock.restart()
    assert read(dock.anyone)[0] == wanted
    assert followed + read(dock.anyone, **({} if cursor is None else {"cursor": cursor}))[0] == wanted
    assert len(dict(dock.kind.walk("runs/run-1/log.jsonl/"))) == 1  # the final form: one part
    assert dock.anyone.get("/v1/runs/run-1/files").json() == ["log.jsonl"]
    assert dock.anyone.get("/v1/runs").json() == ["run-1"]


def test_writers_at_once_never_mix_their_lines(dock, monkeypatch):
    monkeypatch.setattr(runs, "MERGE", 16)
    wrong = []

    def write(writer):
        with httpx.Client(base_url=dock.url, headers=dock.client.headers, timeout=60) as client:
            for n in range(1, 26):
                if (answer := add(client, writer, n, b"".join(b"%s %d %d\n" % (writer.encode(), n, i)
                                                              for i in range(5)))).status_code != 204:
                    wrong.append(answer.text)

    writers = [threading.Thread(target=write, args=(f"w{i}",)) for i in range(4)]
    for thread in writers:
        thread.start()
    for thread in writers:
        thread.join(60)
    assert not wrong
    lines = read(dock.anyone)[0].decode().splitlines()
    assert len(lines) == 4 * 25 * 5
    blocks = [lines[at:at + 5] for at in range(0, len(lines), 5)]
    for block in blocks:
        writer, n, _ = block[0].split()
        assert block == [f"{writer} {n} {i}" for i in range(5)]
    for i in range(4):
        assert [int(block[0].split()[1]) for block in blocks if block[0].startswith(f"w{i} ")] == list(range(1, 26))


def test_a_writer_that_sends_again_until_it_is_answered_adds_each_line_once_though_the_service_dies(program, token):
    answered, stop = 0, threading.Event()
    url = program.start().url
    port = int(url.rsplit(":", 1)[1])

    def kill():
        for wait in (0.15, 0.3, 0.05):
            if stop.wait(wait):
                return
            program.kill()
            program.start(port)

    killing = threading.Thread(target=kill)
    killing.start()
    while killing.is_alive() or answered < 50:
        try:
            answer = httpx.post(f"{url}{LOG}/lines", params={"writer": "w", "sequence": answered + 1}, timeout=30,
                                headers={"Authorization": f"Bearer {token}"}, content=b"line %d\n" % answered)
        except httpx.HTTPError:
            continue
        assert answer.status_code == 204, answer.text
        answered += 1
    stop.set()
    killing.join(60)
    assert httpx.get(f"{url}{LOG}").content == b"".join(b"line %d\n" % n for n in range(answered))


def test_a_stop_in_the_middle_of_a_merge_loses_and_doubles_nothing(dock, monkeypatch):
    for n in range(1, 6):
        add(dock.client, "w", n, b"line %d\n" % n)
    monkeypatch.setattr(dock.kind, "delete", lambda key: (_ for _ in ()).throw(OSError("stopped")))
    assert dock.client.post("/v1/runs/run-1/end").status_code == 503  # the merged part is there, and those it replaces
    monkeypatch.undo()
    assert len(dict(dock.kind.walk("runs/run-1/log.jsonl/"))) == 6
    dock.restart()
    wanted = b"".join(b"line %d\n" % n for n in range(1, 6))
    assert read(dock.anyone)[0] == wanted
    assert add(dock.client, "w", 5, b"line 5\n").status_code == 204  # still known as added
    assert dock.client.post("/v1/runs/run-1/end").status_code == 204
    assert read(dock.anyone)[0] == wanted and len(dict(dock.kind.walk("runs/run-1/log.jsonl/"))) == 1


def test_lines_the_store_may_have_kept_without_saying_so_are_added_once(dock, monkeypatch):
    add(dock.client, "w", 1, b"one\n")
    real = dock.kind.write

    def kept_then_failed(*args, **how):
        real(*args, **how)
        raise OSError("no answer")

    monkeypatch.setattr(dock.kind, "write", kept_then_failed)
    assert add(dock.client, "w", 2, b"two\n").status_code == 503
    monkeypatch.undo()
    assert add(dock.client, "w", 2, b"two\n").status_code == 204
    assert add(dock.client, "w", 3, b"three\n").status_code == 204
    assert read(dock.anyone)[0] == b"one\ntwo\nthree\n"


def test_lines_stay_in_order_when_the_clock_goes_back(dock, monkeypatch):
    now = [2_000_000_000_000_000_000]
    monkeypatch.setattr(runs.time, "time_ns", lambda: now[0])
    given, cursor = b"", None
    for number in range(1, 7):
        now[0] -= 3600 * 10**9
        assert add(dock.client, "w" if number % 2 else "v", (number + 1) // 2, b"%d\n" % number).status_code == 204
        given += b"%d\n" % number
        if cursor is not None:
            assert read(dock.anyone, cursor=cursor)[0] == b"%d\n" % number
        whole, cursor = read(dock.anyone)
        assert whole == given
        if number == 4:
            dock.restart()
    assert dock.client.post("/v1/runs/run-1/end").status_code == 204
    assert read(dock.anyone)[0] == given


def test_a_file_written_whole_is_replaced_whole_and_read_anew(dock):
    name = "/v1/runs/run-1/files/start.json"
    for data in (b"{}", b'{"command": "x"}\n' * 1000):
        assert dock.client.put(name, content=data).status_code == 204
        content, cursor = read(dock.anyone, name)
        assert content == data and read(dock.anyone, name, cursor=cursor)[0] == b""
    dock.client.put(name, content=b"other")
    assert read(dock.anyone, name, cursor=cursor)[0] == b"other"  # another file than the one the cursor was of


def test_a_file_put_among_the_lines_of_a_run_does_not_make_them_unreadable(dock):
    add = lambda number: dock.client.post(f"/v1/runs/r/files/log/lines?writer=w&sequence={number}", content=b"line\n")
    assert add(1).status_code == 204
    for key in ("runs/r/log/x", "runs/r/log/9-w", "runs/r/log/a/b", "runs/r/log/0-0-0", "runs/r/other/x"):
        assert dock.put(key, b"not lines").status_code == 200
        assert dock.anyone.get("/v1/runs/r/files/log").content == b"line\n"
        assert dock.anyone.get("/v1/runs/r/files").json() == ["log"]
    assert add(2).status_code == 204
    dock.restart()
    assert dock.anyone.get("/v1/runs/r/files/log").content == b"line\nline\n"
    assert dock.client.post("/v1/runs/r/end").status_code == 204
    assert dock.anyone.get("/v1/runs/r/files/log").content == b"line\nline\n"
    assert dock.get("runs/r/log/x").content == b"not lines"
