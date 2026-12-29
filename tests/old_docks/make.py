"""How the docks of this folder were made: small docks filled by the two programs that wrote docks before the service,
each on a folder and on a bucket (moto, inside this process).

    in-process    the module dock.api of this repository, as commit 5fa5a06 has it
    before-split  the module dock.api of the repository the dock came from, at its last commit before the dock left it

Neither module is here any more: take the old one's `src` folder (and that of the tools it imports) out of its history,
then run this file where moto is installed, with the old one first on the path:

    PYTHONPATH=OLD/src[:OLD-TOOLS/src] python tests/old_docks/make.py NAME

It writes NAME-folder.zip and NAME-bucket.zip, every file under its name in the store, and NAME.json, what the dock was
given: the sha256 of each file by its key, the records, the results, and the bytes of each run's files. Those come from
what was given to the old program, never from what it read back."""

import hashlib
import json
import os
import random
import sys
import tempfile
import zipfile
from compression import zstd
from pathlib import Path

import boto3
from moto import mock_aws

import dock as old
from dock import api

HERE = Path(__file__).parent
SETTINGS = {"DOCK_ACCESS_KEY_ID": "test", "DOCK_SECRET_ACCESS_KEY": "test"}


def sha(data) -> str:
    return hashlib.sha256(data).hexdigest()


def fill(url, bucket) -> dict:
    chosen = random.Random(7)
    text = b"".join(b"line %d of a text that compresses well\n" % n for n in range(400))
    files = {"empty": b"", "short": b"x", "corpora/c/text": text, "corpora/c/noise": chosen.randbytes(3000),
             "corpora/c/two-frames": text * 120,  # more than one frame of 1 MiB
             # one key is a file and the folder of another: the first is kept compressed, which left room for the folder
             "models/m": text, "models/m/config.json": b'{"width": 4}', "models/m/weights": chosen.randbytes(2000)}
    if bucket:  # where a file kept as it is leaves room too
        files |= {"models/n": chosen.randbytes(50), "models/n/weights": chosen.randbytes(50)}
    for n in range(60):  # names that end as a compressed file's does: kept as they are when they do not shrink
        data = (chosen.randbytes(chosen.randrange(1, 900)), zstd.compress(b"packed by its writer %d\n" % n * 50),
                b"words " * 200)[n % 3]
        files[f"archives/{n:02d}/data{('.zst', '.tar.zst', '')[n // 3 % 3]}"] = data
    for key, data in files.items():
        api.put(url, key, data)
    for data in (text[:500], chosen.randbytes(700)):
        files[api.put_content(url, data)["key"]] = data

    records = {"models/m/files.json": {"name": "m", "files": {"weights": {"sha256": sha(files["models/m/weights"])}}},
               "deliveries/d/delivery.json": {"id": "é", "files": [{"path": f"part-{n}", "bytes": n} for n in range(200)],
                                              "result": None}}
    records = {key: api.put_json(url, key, record) for key, record in records.items()}
    results = {"builds/abc": (b"what the stage gave\n", None), "tokens/def.zst": (text, "the-commit"),
               "steps/0": (b"", "wpt")}
    for name, (data, made_by) in results.items():
        api.put_result(url, *name.split("/"), data, made_by=made_by)

    # a run ended, a run that was still going, and lines two programs added in turn, one of them stopped in a line
    runs = {"2026-01-01-ended": {}, "2026-01-02-going": {}, "2026-01-03-two-writers": {}}
    first, second = (old.open_dock(url, SETTINGS) for _ in range(2))
    for run in list(runs)[:2]:
        first.write_record(run, "start.json", b'{"command": "x"}\n')
        lines = [b'{"n": %d}\n' % n for n in range(50)]
        for line in lines:
            first.append_record(run, "events.jsonl", line)
        first.flush_records()
        runs[run] = {"start.json": b'{"command": "x"}\n', "events.jsonl": b"".join(lines)}
    first.end_records("2026-01-01-ended")
    first.append_record("2026-01-01-ended", "events.jsonl", b"after the end\n")  # a run taken up again
    runs["2026-01-01-ended"]["events.jsonl"] += b"after the end\n"
    said = b""
    for n in range(12):
        writer, line = (first, second)[n % 2], b"writer %d, line %d\n" % (n % 2, n)
        writer.append_record("2026-01-03-two-writers", "log.txt", line)
        said += line
    second.flush_records()
    first.flush_records()
    second.append_record("2026-01-03-two-writers", "log.txt", b"stopped in the mid")
    second.flush_records()
    third = old.open_dock(url, SETTINGS)
    third.append_record("2026-01-03-two-writers", "log.txt", b"a third one\n")
    third.flush_records()
    runs["2026-01-03-two-writers"]["log.txt"] = said + b"stopped in the mid\na third one\n"
    return {"files": {key: sha(data) for key, data in sorted(files.items())}, "records": records,
            "results": {name: [data.decode(), made_by] for name, (data, made_by) in results.items()},
            "runs": {run: {name: data.decode() for name, data in held.items()} for run, held in runs.items()}}


def pack(name, held):
    with zipfile.ZipFile(HERE / f"{name}.zip", "w", zipfile.ZIP_DEFLATED) as out:
        for key, data in sorted(held.items()):
            out.writestr(zipfile.ZipInfo(key), data)


def main(name):
    os.environ |= SETTINGS | {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
                              "AWS_DEFAULT_REGION": "us-east-1"}
    with tempfile.TemporaryDirectory() as folder:
        os.environ["XDG_CACHE_HOME"] = f"{folder}/cache"
        root = Path(folder, "dock")
        root.mkdir()
        given = {"folder": fill(root.as_uri(), bucket=False)}
        pack(f"{name}-folder", {path.relative_to(root).as_posix(): path.read_bytes() for path in root.rglob("*")
                                if path.is_file() and ".local" not in path.relative_to(root).parts})
        with mock_aws():
            client = boto3.client("s3")
            client.create_bucket(Bucket="old")
            given["bucket"] = fill("s3://old/some/prefix", bucket=True)
            pages = client.get_paginator("list_objects_v2").paginate(Bucket="old")
            pack(f"{name}-bucket", {one["Key"].removeprefix("some/prefix/"):
                                    client.get_object(Bucket="old", Key=one["Key"])["Body"].read()
                                    for page in pages for one in page["Contents"]})
    (HERE / f"{name}.json").write_text(json.dumps(given, indent=1, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(*sys.argv[1:])
