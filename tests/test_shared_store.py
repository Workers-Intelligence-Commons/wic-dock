"""What the service leaves alone: every file and every upload it did not write, in a folder or a bucket it may share, and
every file of a dock filled before it."""

import json
import logging
import random
from compression import zstd

import pytest

from dock.domain import blocks
from dock.adapters import claim
from dock.adapters.claim import Claim
from dock.adapters.bucket import Bucket
from dock.adapters.folder import Folder
from dock.services.store import Store
from tests.conftest import Served
from tests.test_old_docks import lay

MIB = 1 << 20
TEXT = b"a line that shrinks\n" * 3000
NOISE = random.Random(5).randbytes(70_000)


def long_window(data) -> bytes:
    return zstd.compress(data, options={zstd.CompressionParameter.window_log: 28,
                                        zstd.CompressionParameter.enable_long_distance_matching: 1})


SEEKABLE = blocks.compressed(TEXT * 40)
KEPT = {  # files an earlier version kept under their own key, since they shrink no more
    "corpora/one-block.zst": zstd.compress(random.Random(6).randbytes(MIB)),
    "corpora/long.zst": long_window(random.Random(7).randbytes(3 * MIB)),
    "corpora/cut.zst": SEEKABLE[:-5],
    "corpora/cut-early.zst": SEEKABLE[:100],
    "corpora/followed.zst": SEEKABLE + b"more",
    "corpora/twice.zst": SEEKABLE + SEEKABLE,
    "corpora/noise.zst": NOISE,
    "corpora/none.zst": b"",
    "both.zst": NOISE[1:],
    "both.zst.zst": NOISE[2:],
}
PACKED = {  # and files it compressed, under their key and .zst
    "corpora/text": TEXT, "corpora/large": TEXT * 60, "corpora/empty": b"", "notes.zst": TEXT, "t.zst.zst": TEXT[1:],
}
GIVEN = KEPT | PACKED


def everything(kind) -> dict:
    """{name: what changes when the file does} of all that is where a dock is, but for its own folder of work."""
    if isinstance(kind, Bucket):
        found = kind.client.list_objects_v2(Bucket=kind.bucket).get("Contents", [])
        return {one["Key"]: (one["ETag"], one["LastModified"], one["Size"]) for one in found
                if not one["Key"].endswith(".dock-service")}
    return {path.relative_to(kind.root).as_posix(): (path.lstat().st_ino, path.lstat().st_mtime_ns, path.lstat().st_size)
            for path in kind.root.rglob("*") if ".local" not in path.parts and not path.is_dir()}


def listed(dock) -> list[str]:
    keys = [one["key"] for one in dock.anyone.get("/v1/files", params={"prefix": ""}).json()["files"]]
    assert keys == sorted(set(keys))
    return keys


def held(dock, keys=None) -> dict:
    """Every file the service lists, or those of the keys, as it gives them."""
    keys = listed(dock) if keys is None else keys
    found = {}
    for key in keys:
        answer = dock.get(key, **{"Accept-Encoding": "identity"})
        assert answer.status_code == 200, (key, answer.text)
        found[key] = answer.content
    return found


def fill(kind):
    lay(kind, KEPT | {f"{key}.zst": blocks.compressed(data) for key, data in PACKED.items()})


def test_opening_an_old_dock_changes_nothing_and_gives_every_file(dock):
    dock.stop()
    fill(dock.kind)
    before = everything(dock.kind)
    dock.start()
    assert held(dock) == GIVEN
    dock.restart()
    assert held(dock) == GIVEN
    keys, page = [], {"after": ""}
    while page["after"] is not None:
        after = {"after": page["after"]} if page["after"] else {}
        page = dock.anyone.get("/v1/files", params={"prefix": "", "limit": 2, **after}).json()
        keys += [one["key"] for one in page["files"]]
    assert keys == sorted(GIVEN)
    assert everything(dock.kind) == before


@pytest.mark.parametrize("data", [TEXT, NOISE], ids=["compressed", "as it is"])
def test_no_later_request_for_one_key_reaches_the_file_of_another(dock, data):
    """Each key of an old dock, and each its file could be taken for, written then removed."""
    dock.stop()
    fill(dock.kind)
    dock.start()
    expected = dict(GIVEN)
    near = {key.removesuffix(".zst") for key in GIVEN} | {f"{key}.zst" for key in GIVEN}

    def all_is_there(expected, key):
        """With the bytes of the keys that are the same but for .zst, the only ones a file could be taken for."""
        assert listed(dock) == sorted(expected), key
        close = {one: data for one, data in expected.items() if one.partition(".zst")[0] == key.partition(".zst")[0]}
        assert held(dock, close) == close, key

    for key in sorted(near - set(GIVEN)) + sorted(GIVEN):
        assert dock.get(key).status_code == (200 if key in GIVEN else 404), key
        assert dock.put(key, data).status_code == 200
        all_is_there(expected | {key: data}, key)
        assert dock.client.delete("/v1/file", params={"key": key}).status_code == 204
        expected.pop(key, None)
        all_is_there(expected, key)
    assert everything(dock.kind) == {}


def test_a_compressed_file_an_old_dock_lost_the_end_of_is_said(dock, caplog):
    """It cannot be told from a file its caller cut: it stays under the name it has, and the log says so."""
    dock.stop()
    lay(dock.kind, {"corpora/text.zst": SEEKABLE[:-5]})
    dock.start()
    with caplog.at_level(logging.WARNING, "dock"):
        for _ in range(2):
            assert dock.get("corpora/text").status_code == 404
    [said] = [one.getMessage() for one in caplog.records if "corpora/text.zst" in one.getMessage()]
    assert "corpora/text is not on the dock" in said
    assert dock.get("corpora/text.zst").content == SEEKABLE[:-5]


@pytest.fixture(params=["folder", "bucket", "bucket without prefix"])
def shared(request, tmp_path):
    """A dock where another program has files already. before: how they were when no service had started."""
    if request.param == "folder":
        (tmp_path / "dock").mkdir()
        kind = Folder(tmp_path / "dock")
    else:
        kind = Bucket(request.getfixturevalue("bucket"), "wic-test", "" if "without" in request.param else "p",
                      part=5 * MIB, notes=tmp_path / "uploads")
    theirs = {"backups/db.sql.zst": zstd.compress(NOISE), "photos/raw.zst": zstd.compress(NOISE)[:-9], "a.tar": NOISE,
              ".partial-theirs": b"x", ".hidden/file.zst": b"y", "sp ace/\u00e9.zst": b"z", "x!.zst.part": b"w"}
    lay(kind, theirs)
    if isinstance(kind, Folder):
        outside = tmp_path / "outside"
        (outside / "folder").mkdir(parents=True)
        for path in (outside / "mine.tar.zst", outside / "folder" / "inside.zst"):
            path.write_bytes(zstd.compress(NOISE))
        (kind.root / "mine.tar.zst").symlink_to(outside / "mine.tar.zst")
        (kind.root / "linked").symlink_to(outside / "folder")
        (kind.root / "nowhere.zst").symlink_to(outside / "gone")
    else:
        for key in ("p/theirs", "photos/big.raw"):
            begun = kind.client.create_multipart_upload(Bucket="wic-test", Key=key)
            kind.client.upload_part(Bucket="wic-test", Key=key, UploadId=begun["UploadId"], PartNumber=1, Body=NOISE)
    before = everything(kind)
    served = Served(kind, tmp_path / "incoming")
    served.before = before
    yield served
    served.stop()


def under_way(kind) -> set:
    return {one["Key"] for one in kind.client.list_multipart_uploads(Bucket="wic-test").get("Uploads") or []}


def test_the_files_and_uploads_of_another_program_stay_as_they_are(shared, tmp_path):
    kind = shared.kind
    outside = {path: path.read_bytes() for path in (tmp_path / "outside").rglob("*.zst")}
    large = random.Random(9).randbytes(6 * MIB)
    for key, data in (("ours", TEXT), ("ours/too", NOISE), ("a.tar/below", TEXT), ("backups/db.sql", TEXT), ("large", large)):
        assert shared.put(key, data).status_code == 200
        assert shared.get(key).content == data
    assert not list(tmp_path.glob("uploads/*"))  # none is under way any more
    shared.restart()
    assert not [key for key in held(shared) if key.startswith("linked/")]
    for key in ("ours", "ours/too", "a.tar/below", "backups/db.sql", "large"):
        assert shared.client.delete("/v1/file", params={"key": key}).status_code == 204
    shared.restart()
    assert everything(kind) == shared.before
    assert {path: path.read_bytes() for path in outside} == outside
    if isinstance(kind, Bucket):
        assert under_way(kind) == {"p/theirs", "photos/big.raw"}


def test_only_the_uploads_the_service_wrote_down_are_given_up(bucket, tmp_path, monkeypatch):
    """Those a service died in, once the next one starts. One of the same key that another program began stays."""
    kind = Bucket(bucket, "wic-test", "p", part=5 * MIB, notes=tmp_path / "uploads")
    theirs = bucket.create_multipart_upload(Bucket="wic-test", Key="p/file")["UploadId"]
    source = tmp_path / "source"
    source.write_bytes(bytes(6 * MIB))

    def cut(**_):
        assert len(list((tmp_path / "uploads").iterdir())) == 1  # before any part is sent
        raise ConnectionError("cut")

    with monkeypatch.context() as patched:
        patched.setattr(bucket, "upload_part", cut)
        patched.setattr(kind, "_give_up", lambda upload: None)  # as when the service is killed there
        with pytest.raises(ConnectionError):
            kind.write("file", source)

    def numbers():
        return {one["UploadId"] for one in bucket.list_multipart_uploads(Bucket="wic-test").get("Uploads") or []}

    assert len(numbers()) == 2
    (tmp_path / "uploads" / "cut").write_text('{"Bucket": "wic-t')
    again = Bucket(bucket, "wic-test", "p", notes=tmp_path / "uploads")
    again.recover()
    assert numbers() == {theirs} and not list((tmp_path / "uploads").iterdir())


def test_a_bucket_is_asked_for_nothing_outside_its_prefix(bucket, tmp_path):
    """Its keys can be limited to it."""
    from botocore.exceptions import ClientError

    asked = []

    def allowed(params, model, **_):
        asked.append(model.name)
        if not params.get("Key", params.get("Prefix", "")).startswith("dock/"):
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "not yours"}}, model.name)

    bucket.meta.events.register("before-parameter-build.s3", allowed)
    served = Served(Bucket(bucket, "wic-test", "dock", part=5 * MIB, notes=tmp_path / "uploads"), tmp_path / "incoming")
    served.claim = lambda: Claim(served.kind, tmp_path, None)
    served.restart()
    try:
        assert served.anyone.get("/v1/health").status_code == 204
        assert served.put("a", TEXT).status_code == served.put("large", random.Random(9).randbytes(6 * MIB)).status_code == 200
        assert served.client.post("/v1/runs/r/files/f/lines?writer=w&sequence=1", content=b"1\n").status_code == 204
        assert served.client.post("/v1/runs/r/end").status_code == 204
        assert set(served.anyone.get("/v1/files?prefix=").json()["files"][0]) == {"key", "stored_bytes"}
        assert served.anyone.get("/v1/runs").json() == ["r"]
        assert served.client.delete("/v1/file?key=a").status_code == 204
    finally:
        served.stop()
    assert {"ListObjectsV2", "CreateMultipartUpload", "PutObject", "DeleteObject"} <= set(asked)


# One service at a time

def test_a_second_service_is_refused_before_it_touches_what_the_first_is_writing(dock):
    with dock.store.gather() as gathered:
        gathered.write(NOISE)
        files = sorted(dock.folder.iterdir())
        assert files
        with pytest.raises(Exception, match="another dock service already runs"):
            Store(dock.kind, dock.folder).open()
        assert sorted(dock.folder.iterdir()) == files


def test_a_service_that_cannot_make_sure_it_is_alone_writes_nothing(bucket, tmp_path, monkeypatch):
    late = [0.0]
    now = claim._now
    monkeypatch.setattr("dock.adapters.claim._now", lambda: now() + late[0])
    served = Served(Bucket(bucket, "wic-test", "p"), tmp_path / "incoming")
    served.claim = lambda: Claim(served.kind, tmp_path, None)
    served.restart()
    try:
        assert served.put("a", TEXT).status_code == 200
        late[0] = 3600  # the time its last sign is good for went by
        for answer in (served.put("a", NOISE), served.put("b", NOISE), served.client.delete("/v1/file?key=a"),
                       served.client.post("/v1/runs/r/files/f/lines?writer=w&sequence=1", content=b"1\n")):
            assert (answer.status_code, answer.json()["code"]) == (503, "unavailable")
        assert held(served) == {"a": TEXT}
    finally:
        served.stop()


def test_a_service_that_stops_frees_the_bucket_for_one_on_another_machine(bucket, tmp_path, monkeypatch):
    def waited(_):
        raise AssertionError("it waited for a service that had stopped")

    monkeypatch.setattr("dock.adapters.claim.time.sleep", waited)
    kind = Bucket(bucket, "wic-test", "p")
    for machine in ("one", "two"):
        store = Store(kind, tmp_path / machine / "incoming", Claim(kind, tmp_path / machine, None))
        store.open()
        assert kind.look(".dock-service")
        store.close()


# An upload S3 no longer knows

@pytest.mark.parametrize("done", [True, False], ids=["it was completed", "it was not"])
def test_an_upload_the_store_no_longer_knows_is_stored_only_if_its_file_is_there(bucket, tmp_path, monkeypatch, done):
    served = Served(Bucket(bucket, "wic-test", "p", part=5 * MIB), tmp_path / "incoming")
    old, new = random.Random(1).randbytes(6 * MIB), random.Random(2).randbytes(6 * MIB)
    try:
        assert served.put("a", old).status_code == 200
        complete = bucket.complete_multipart_upload

        def again(**asked):  # boto3 asks a second time when the first answer never came
            if done:
                complete(**asked)
            else:
                bucket.abort_multipart_upload(**{name: asked[name] for name in ("Bucket", "Key", "UploadId")})
            from botocore.exceptions import ClientError
            raise ClientError({"Error": {"Code": "NoSuchUpload", "Message": "gone"}}, "CompleteMultipartUpload")

        monkeypatch.setattr(bucket, "complete_multipart_upload", again)
        answer = served.put("a", new)
        assert answer.status_code == (200 if done else 503), json.dumps(answer.json())
        assert served.get("a").content == (new if done else old)
    finally:
        served.stop()


def test_no_address_set_for_other_programs_is_read(tmp_path, monkeypatch):
    from dock.runtime import s3_client

    (tmp_path / "config").write_text("[default]\nendpoint_url = http://127.0.0.1:9\n")
    keys = {"access_key_id": "k", "secret_access_key": "s"}
    plain = s3_client(keys).meta.endpoint_url
    assert plain.startswith("https://") and "amazonaws.com" in plain
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:9")
    assert s3_client(keys).meta.endpoint_url == plain
    assert s3_client(keys | {"endpoint_url": "http://127.0.0.1:10"}).meta.endpoint_url == "http://127.0.0.1:10"
