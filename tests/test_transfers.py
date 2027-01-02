"""How much of a file goes to a bucket, or comes from it, at once: what the free memory allows, measured live."""

import os
import random
import threading
import time

import pytest

from dock import sizing
from dock import transfers
from dock.adapters.bucket import Bucket
from dock.services.stored import Stored
from dock.transfers import Transfers

GIB = 1 << 30


class Machine:
    """A machine of 100 GiB on which a part in flight takes `part` bytes and other programs take `others`."""

    def __init__(self, monkeypatch, part=10 * GIB):
        self.part, self.others, self.running, self.most = part, 0, 0, 0
        self.lock = threading.Lock()
        monkeypatch.setattr(sizing, "memory", lambda: (100 * GIB - self.others - self.running * part, 100 * GIB))
        monkeypatch.setattr(sizing, "held", lambda: GIB + self.running * part)
        monkeypatch.setattr(sizing, "SAMPLE", 0.0)
        monkeypatch.setattr(transfers, "POLL", 0.01)

    def carry(self, number):
        with self.lock:
            self.running += 1
            self.most = max(self.most, self.running)
        time.sleep(0.02)
        with self.lock:
            self.running -= 1
        return number


def test_the_parts_in_flight_follow_the_free_memory(monkeypatch):
    machine = Machine(monkeypatch)
    carried = Transfers(32, settle=0.0)
    assert carried.run(machine.carry, range(60)) == list(range(60))
    assert 4 <= machine.most <= 7  # a quarter of the memory stays free: seven parts of ten GiB at most
    machine.others, machine.most = 60 * GIB, 0  # another program takes the memory: one part, always, and no second
    assert carried.run(machine.carry, range(10)) == list(range(10))
    assert machine.most <= 2
    machine.others, machine.most = 0, 0  # and it leaves
    carried.run(machine.carry, range(60))
    assert 4 <= machine.most <= 7


def test_a_reader_gets_the_parts_in_order_and_what_it_leaves_waiting_counts(monkeypatch):
    machine = Machine(monkeypatch, part=GIB)
    carried = Transfers(5, settle=0.0)
    started = []

    def fetch(number):
        started.append(number)
        return machine.carry(number)

    reader = carried.in_order(fetch, range(40))
    for wanted in range(20):
        assert next(reader) == wanted
        time.sleep(0.005)
        assert len(started) <= wanted + 1 + 5  # a slow reader is not run ahead of past the limit
    reader.close()  # it went away: its parts free their place
    assert list(carried.in_order(machine.carry, range(10))) == list(range(10))
    assert not carried.started


def test_uploads_at_once_share_one_limit_of_parts_in_flight(tmp_path, monkeypatch):
    # files stored at the same moment must not multiply the connections to S3: their parts share one limit
    machine = Machine(monkeypatch, part=1)  # the limit alone decides
    sent = {}

    class Client:
        def create_multipart_upload(self, Bucket, Key):
            return {"UploadId": Key}

        def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
            machine.carry(PartNumber)
            sent.setdefault(Key, {})[PartNumber] = Body
            return {"ETag": f"{Key}-{PartNumber}"}

        def get_paginator(self, name):
            return self

        def paginate(self, Bucket, Prefix):
            return [{}]

        def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
            sent[Key]["done"] = [part["PartNumber"] for part in MultipartUpload["Parts"]]
            return {"ETag": f"{Key}-done"}

    bucket = Bucket(Client(), "bucket", "", part=10, sending=Transfers(3, settle=0.0))
    files = {}
    for name in ("one", "two"):
        files[name] = tmp_path / name
        files[name].write_bytes(name.encode() * 60)  # 180 bytes: 18 parts
    held = {name: path.read_bytes() for name, path in files.items()}  # an upload takes its file away
    uploads = [threading.Thread(target=bucket.write, args=(name, path)) for name, path in files.items()]
    for upload in uploads:
        upload.start()
    for upload in uploads:
        upload.join(60)
    assert machine.most == 3  # three at once in all, not three for each upload
    for name, data in held.items():
        parts = sent[name]
        assert parts.pop("done") == list(range(1, 19))
        assert b"".join(parts[number] for number in sorted(parts)) == data


def test_a_failed_part_stops_the_parts_of_its_upload_that_have_not_started(tmp_path):
    # after a part fails, sending the parts still waiting only wastes the link before the upload is aborted
    sent, aborted = [], []

    class Client:
        def create_multipart_upload(self, Bucket, Key):
            return {"UploadId": Key}

        def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
            sent.append(PartNumber)
            raise ConnectionError("the link dropped")

        def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
            raise AssertionError("an upload with a failed part is never completed")

        def abort_multipart_upload(self, Bucket, Key, UploadId):
            aborted.append(Key)

        def get_paginator(self, name):
            return self

        def paginate(self, Bucket, Prefix):
            return [{}]

    source = tmp_path / "file"
    source.write_bytes(b"x" * 60)  # 6 parts of 10 bytes
    with pytest.raises(ConnectionError, match="the link dropped"):
        Bucket(Client(), "bucket", "", part=10, sending=Transfers(1)).write("file", source)
    assert len(sent) == 1
    assert aborted == ["file"]


@pytest.mark.parametrize("compressed", [True, False])
def test_a_file_of_a_bucket_is_fetched_several_parts_at_once_and_given_in_order(bucket, monkeypatch, compressed):
    from dock.domain import blocks

    machine = Machine(monkeypatch, part=1)
    monkeypatch.setattr(transfers, "_made", {"downloads": Transfers(4, settle=0.0)})
    monkeypatch.setattr(transfers, "LARGEST", 1 << 20)
    words = random.Random(1).choices([b"a", b"few", b"words"], k=4_000_000)
    data = b" ".join(words) if compressed else os.urandom(9 << 20)
    kind = Bucket(bucket, "wic-test", "p")
    name = "file.zst" if compressed else "file"
    kind.write(name, blocks.compressed(data) if compressed else data)
    real = kind.read

    def slow(*asked):
        machine.carry(0)
        return real(*asked)

    found = Stored(kind, name)
    assert found.size == len(data)
    monkeypatch.setattr(kind, "read", slow)
    assert b"".join(found.pieces()) == data
    assert b"".join(found.pieces(12_345, 5_000_000)) == data[12_345:5_000_000]
    assert 2 <= machine.most <= 4


def test_the_memory_of_a_container_is_the_one_that_counts(tmp_path, monkeypatch):
    """What the machine has free means nothing to a program that may not take it."""
    def group(folder, most, now, files):
        folder.mkdir(exist_ok=True)
        (folder / "memory.max").write_text(f"{most}\n")
        (folder / "memory.current").write_text(f"{now}\n")
        (folder / "memory.stat").write_text(f"anon 5\ninactive_file {files}\n")

    monkeypatch.setattr(sizing, "GROUPS", tmp_path)
    available, total = sizing._within_groups(50 * GIB, 100 * GIB)
    assert (available, total) == (50 * GIB, 100 * GIB)  # no limit is said
    group(tmp_path, 2 * GIB, GIB, GIB // 2)
    assert sizing._within_groups(50 * GIB, 100 * GIB) == (GIB + GIB // 2, 2 * GIB)
    group(tmp_path, "max", GIB, 0)
    assert sizing._within_groups(50 * GIB, 100 * GIB) == (50 * GIB, 100 * GIB)
    group(tmp_path, GIB, 3 * GIB, 0)
    assert sizing._within_groups(50 * GIB, 100 * GIB) == (0, GIB)
