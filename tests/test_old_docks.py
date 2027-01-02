"""Docks filled before the service was the only one to write them (old_docks/make.py says how) are opened, read and
gone on with."""

import hashlib
import io
import json
import zipfile
from pathlib import Path

import httpx
import pytest

from dock.domain import blocks
from dock.adapters.bucket import Bucket

HERE = Path(__file__).parent / "old_docks"


def sha(data) -> str:
    return hashlib.sha256(data).hexdigest()


def held(name) -> dict:
    with zipfile.ZipFile(HERE / f"{name}.zip") as packed:
        return {one: packed.read(one) for one in packed.namelist()}


def lay(kind, files):
    """The files of an old dock under the very names it had them under."""
    for name, data in files.items():
        if isinstance(kind, Bucket):
            kind.client.put_object(Bucket=kind.bucket, Key=kind.key(name), Body=data)
        else:
            path = kind.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)


def empty(dock):
    """The store as if no service had opened it."""
    dock.stop()


def listed(client) -> list[str]:
    return [one["key"] for one in client.get("/v1/files", params={"prefix": "", "limit": 10_000}).json()["files"]]


def check(client, given):
    """Everything the old program was given is there, under the names it was given."""
    names = {f"runs/{run}/{name}" for run, files in given["runs"].items() for name in files}
    keys = listed(client)
    assert [key for key in keys if not key.startswith("runs/")] == sorted(
        [*given["files"], *given["records"], *(f"cache/{name}" for name in given["results"])])
    assert all(any(key.startswith(name) for name in names) for key in keys if key.startswith("runs/"))
    for key, digest in given["files"].items():
        answer = client.get("/v1/file", params={"key": key}, headers={"Accept-Encoding": "identity"})
        assert answer.status_code == 200 and sha(answer.content) == digest, key
        assert client.head("/v1/file", params={"key": key}).headers["content-length"] == str(len(answer.content))
        if key.startswith("cache/files/"):
            assert client.get(f"/v1/contents/{digest}").content == answer.content
        if answer.content:
            part = client.get("/v1/file", params={"key": key}, headers={"Range": "bytes=-7"})
            assert part.status_code == 206 and part.content == answer.content[-7:]
    for key, record in given["records"].items():
        assert client.get("/v1/record", params={"key": key}).json() == record
    for name, (data, made_by) in given["results"].items():
        answer = client.get(f"/v1/results/{name}")
        assert (answer.content.decode(), answer.headers.get("made-by")) == (data, made_by)
    assert client.get("/v1/runs").json() == sorted(given["runs"])
    for run, files in given["runs"].items():
        assert client.get(f"/v1/runs/{run}/files").json() == sorted(files)
        for name, data in files.items():
            assert client.get(f"/v1/runs/{run}/files/{name}").text == data


@pytest.mark.parametrize("name", ["before-split", "in-process"])
def test_an_old_dock_gives_every_file_record_result_and_log_it_was_given(dock, name):
    where = "bucket" if isinstance(dock.kind, Bucket) else "folder"
    given = json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))[where]
    empty(dock)
    lay(dock.kind, held(f"{name}-{where}"))
    dock.start()
    check(dock.anyone, given)
    dock.restart()  # and still once it was brought up to date
    check(dock.anyone, given)

    # it is gone on with: a run, a file whose name ends as a compressed one's, and the folder of a file
    for run, files in given["runs"].items():
        for name in files:
            if name == "start.json":
                continue
            _, cursor = (answer := dock.anyone.get(f"/v1/runs/{run}/files/{name}")).content, answer.headers["next-cursor"]
            sent = dock.client.post(f"/v1/runs/{run}/files/{name}/lines", params={"writer": "new", "sequence": 1},
                                    content=b"by the service\n")
            assert sent.status_code == 204
            assert dock.anyone.get(f"/v1/runs/{run}/files/{name}", params={"cursor": cursor}).text == "by the service\n"
            given["runs"][run][name] += "by the service\n"
        assert dock.client.post(f"/v1/runs/{run}/end").status_code == 204
    for key in [key for key in given["files"] if key.endswith(".zst")][:4] + ["models/m", "corpora/c/noise/inside"]:
        assert dock.put(key, b"new " + key.encode()).status_code == 200
        given["files"][key] = sha(b"new " + key.encode())
    for key in [key for key in given["files"] if key.endswith(".zst")][4:8]:
        assert dock.client.delete("/v1/file", params={"key": key}).status_code == 204
        del given["files"][key]
    check(dock.anyone, given)
    dock.restart()
    check(dock.anyone, given)


def test_the_program_opens_an_old_dock(program):
    given = json.loads((HERE / "before-split.json").read_text(encoding="utf-8"))["folder"]
    with zipfile.ZipFile(HERE / "before-split-folder.zip") as packed:
        packed.extractall(program.folder / "dock")
    with httpx.Client(base_url=program.start().url) as client:
        check(client, given)


def test_a_zip_of_an_old_dock_holds_what_its_maker_lists():
    """The zips and their json were made together: a file of one alone says so here."""
    for name in ("before-split", "in-process"):
        given = json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))
        for where in ("folder", "bucket"):
            files = held(f"{name}-{where}")
            for key, digest in given[where]["files"].items():
                data = files.get(key) if key in files else None
                if data is None:
                    data = io.BytesIO(files[f"{key}.zst"]).read()
                    table = blocks.SeekTable.parse(data)
                    data = b"".join(blocks.frame(data[table.stored[i]:table.stored[i + 1]],
                                                 table.original[i + 1] - table.original[i]) for i in range(table.count))
                assert sha(data) == digest, key
