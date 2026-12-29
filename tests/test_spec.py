"""Every route of openapi.yaml, asked over HTTP, and each answer checked against what the description says of it."""

import hashlib
import json
import re
from pathlib import Path

import pytest
import yaml
from jsonschema import Draft202012Validator

ROOT = Path(__file__).parents[1]
SPEC = yaml.safe_load((Path(__file__).parents[1] / "openapi.yaml").read_text(encoding="utf-8"))
METHODS = ("get", "head", "put", "post", "delete")
CONTENT = b"what a file holds\n" * 100
SHA = hashlib.sha256(CONTENT).hexdigest()
FILE, NONE, RUN = {"key": "models/m/file"}, {"key": "models/none"}, "/v1/runs/run-1"
LINES = {"writer": "w1", "sequence": 1}
STATUS = {"invalid": 400, "unauthorized": 401, "not_found": 404, "mixed_record": 409, "out_of_sequence": 409,
          "record_too_large": 413, "file_too_large": 413, "range_not_satisfiable": 416, "digest_mismatch": 422,
          "headers_too_large": 431, "corrupt": 500, "internal": 500, "busy": 503, "unavailable": 503}

# (operation, path, what the request holds, the status its answer must have), in the order they are asked
ASKED = [
    ("getHealth", "/v1/health", {}, 204),
    ("putFile", "/v1/file", {"params": FILE | {"sha256": SHA}, "content": CONTENT}, 200),
    ("putFile", "/v1/file", {"params": FILE | {"sha256": "0" * 64}, "content": CONTENT}, 422),
    ("putFile", "/v1/file", {"params": {"key": "/not/a/key"}, "content": CONTENT}, 400),
    ("headFile", "/v1/file", {"params": FILE}, 200),
    ("headFile", "/v1/file", {"params": NONE}, 404),
    ("getFile", "/v1/file", {"params": FILE}, 200),
    ("getFile", "/v1/file", {"params": FILE, "headers": {"Range": "bytes=5-20"}}, 206),
    ("getFile", "/v1/file", {"params": FILE, "headers": {"Range": "bytes=99999-"}}, 416),
    ("getFile", "/v1/file", {"params": NONE}, 404),
    ("listFiles", "/v1/files", {"params": {"prefix": "models/"}}, 200),
    ("listFiles", "/v1/files", {"params": {"prefix": "", "limit": 0}}, 400),
    ("listFolders", "/v1/folders", {"params": {"prefix": "models/"}}, 200),
    ("listFolders", "/v1/folders", {"params": {"prefix": "models"}}, 400),
    ("deleteFile", "/v1/file", {"params": FILE}, 204),
    ("putContent", f"/v1/contents/{SHA}", {"content": CONTENT}, 200),
    ("putContent", f"/v1/contents/{SHA}", {"content": b"another"}, 422),
    ("headContent", f"/v1/contents/{SHA}", {}, 200),
    ("headContent", f"/v1/contents/{'0' * 64}", {}, 404),
    ("getContent", f"/v1/contents/{SHA}", {}, 200),
    ("getContent", f"/v1/contents/{SHA}", {"headers": {"Range": "bytes=-7"}}, 206),
    ("getContent", f"/v1/contents/{'0' * 64}", {}, 404),
    ("putRecord", "/v1/record", {"params": {"key": "models/m/record.json"}, "json": {"id": "m"}}, 200),
    ("putRecord", "/v1/record", {"params": {"key": "models/m/record.json"}, "json": ["not an object"]}, 400),
    ("getRecord", "/v1/record", {"params": {"key": "models/m/record.json"}}, 200),
    ("getRecord", "/v1/record", {"params": NONE}, 404),
    ("putResult", "/v1/results/builds/abc", {"params": {"made_by": "a-commit"}, "content": CONTENT}, 200),
    ("putResult", "/v1/results/builds/abc", {"params": {"made_by": "two words"}, "content": CONTENT}, 400),
    ("getResult", "/v1/results/builds/abc", {}, 200),
    ("getResult", "/v1/results/builds/none", {}, 404),
    ("appendRunLines", f"{RUN}/files/events.jsonl/lines", {"params": LINES, "content": b"one\n"}, 204),
    ("appendRunLines", f"{RUN}/files/events.jsonl/lines", {"params": LINES | {"sequence": 3}, "content": b"x\n"}, 409),
    ("writeRunFile", f"{RUN}/files/start.json", {"content": b"{}"}, 204),
    ("writeRunFile", f"{RUN}/files/events.jsonl", {"content": b"{}"}, 409),
    ("appendRunLines", f"{RUN}/files/start.json/lines", {"params": LINES, "content": b"one\n"}, 409),
    ("readRunFile", f"{RUN}/files/events.jsonl", {}, 200),
    ("readRunFile", f"{RUN}/files/none", {}, 404),
    ("readRunFile", f"{RUN}/files/events.jsonl", {"params": {"cursor": "not one"}}, 400),
    ("listRunFiles", f"{RUN}/files", {}, 200),
    ("listRunFiles", "/v1/runs/none/files", {}, 200),
    ("listRuns", "/v1/runs", {}, 200),
    ("endRun", f"{RUN}/end", {}, 204),
    ("endRun", f"{RUN}/end", {}, 204),
]


def found(node):
    """What a reference of the description points at, or the node itself."""
    while "$ref" in node:
        target = SPEC
        for part in node["$ref"].removeprefix("#/").split("/"):
            target = target[part]
        node = target
    return node


def check(value, schema):
    Draft202012Validator({**schema, "components": SPEC["components"]}).validate(value)


def check_answer(operation, answer):
    described = operation["responses"].get(str(answer.status_code)) or operation["responses"]["default"]
    described = found(described)
    for name, header in described.get("headers", {}).items():
        header = found(header)
        assert name in answer.headers or not header.get("required", name == "Content-Range"), name
        if name in answer.headers:
            value = answer.headers[name]
            check(int(value) if header["schema"]["type"] == "integer" else value, header["schema"])
    if "content" not in described:
        assert not answer.content
        return
    [(media, body)] = described["content"].items()
    assert answer.headers["content-type"] == media
    if media != "application/octet-stream":
        check(answer.json(), body["schema"])
    if media == "application/problem+json":
        assert answer.json()["status"] == answer.status_code == STATUS[answer.json()["code"]]


def test_every_route_answers_as_the_description_says(dock):
    operations = {operation["operationId"]: (method, path, operation) for path, item in SPEC["paths"].items()
                  for method, operation in item.items() if method in METHODS}
    assert {name for name, *_ in ASKED} == set(operations)
    for name, path, holds, status in ASKED:
        method, template, operation = operations[name]
        assert re.fullmatch(re.sub(r"\{\w+\}", "[^/]+", template), path)
        opened = operation.get("security") == []  # anyone may ask it
        if not opened:
            refused = dock.anyone.request(method, path, **holds)
            assert refused.status_code == 401, (name, refused.text)
            check_answer(operation, refused)
        answer = (dock.anyone if opened else dock.client).request(method, path, **holds)
        assert answer.status_code == status, (name, holds, answer.text)
        check_answer(operation, answer)


def test_what_is_not_a_route_is_a_problem_too(dock):
    for method, path, status in (("GET", "/v1/nothing", 404), ("DELETE", "/v1/files", 400), ("POST", "/v1/file", 400)):
        answer = dock.client.request(method, path)
        assert answer.status_code == status and answer.headers["content-type"] == "application/problem+json"
        check(json.loads(answer.content), SPEC["components"]["schemas"]["Problem"])
    assert dock.client.head("/v1/files", params={"prefix": ""}).status_code == 400


def test_the_version_is_said_in_one_place_and_the_rest_follows(dock):
    """A caller compares the header with the info.version of its copy of the description."""
    import tomllib
    from importlib.metadata import version

    said = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    assert SPEC["info"]["version"] == said == version("wic-dock")
    answer = dock.anyone.get("/v1/health")
    assert (answer.status_code, answer.content, answer.headers["service-version"]) == (204, b"", said)


def test_the_limits_are_those_the_description_gives():
    from dock import service, store
    from dock_app import connections

    for said, held in (("32 MiB", store.RECORD_MAX == 32 << 20), ("1 TiB", service.FILE_MAX == 1 << 40),
                       ("64 KiB, and 60 seconds", (connections.HEADERS_MAX, connections.HEADERS_TIME) == (64 << 10, 60)),
                       ("| 512 *", service.REQUESTS_MAX == 512), ("300 seconds *", connections.STALLED == 300),
                       ("60 seconds and 1 GiB", (service.DROPPING, service.DROPPED) == (60, 1 << 30))):
        assert said in SPEC["info"]["description"] and held, said


def test_every_error_of_the_code_is_in_the_description_with_its_status():
    from dock import errors

    told = set(SPEC["components"]["schemas"]["Problem"]["properties"]["code"]["enum"])
    made = {one.code: one.status for one in vars(errors).values() if isinstance(one, type) and
            issubclass(one, errors.DockError) and getattr(one, "code", None)}
    assert told == set(STATUS)
    for code, status in made.items():
        assert STATUS.get(code, status) == status
    assert told - {"internal", "corrupt"} <= set(made) | {"internal"}


def test_the_packages_hold_the_description_and_the_license(tmp_path):
    import shutil
    import subprocess
    import tarfile
    import zipfile

    if not shutil.which("uv"):
        pytest.skip("uv builds the packages")
    subprocess.run(["uv", "build", "--offline", "-q", "-o", tmp_path, ROOT], check=True, timeout=120, capture_output=True)
    [wheel], [source] = tmp_path.glob("*.whl"), tmp_path.glob("*.tar.gz")
    license = (ROOT / "LICENSE").read_bytes()
    with zipfile.ZipFile(wheel) as packed:
        names = packed.namelist()
        assert packed.read(next(name for name in names if name.endswith("LICENSE"))) == license
        assert packed.read("dock/openapi.yaml") == (ROOT / "openapi.yaml").read_bytes()
    with tarfile.open(source) as packed:
        assert any(name.endswith("/LICENSE") for name in packed.getnames())


def test_the_licenses_page_names_every_locked_package():
    import tomllib

    locked = {(one["name"], one["version"]) for one in tomllib.loads((ROOT / "uv.lock").read_text())["package"]
              if one["name"] != "wic-dock"}
    rows = re.findall(r"^\| ([\w.-]+) \| ([\w.]+) \| .+ \|$", (ROOT / "docs" / "licenses.md").read_text(), re.M)
    assert set(rows) - {("Package", "Version")} == locked


def test_a_head_of_a_dock_that_cannot_answer_is_described(dock):
    dock.store.kind.look = lambda name: (_ for _ in ()).throw(ConnectionError("the store is away"))
    try:
        for path, how in (("/v1/file", {"params": FILE}), (f"/v1/contents/{SHA}", {})):
            answer = dock.anyone.head(path, **how)
            template = "/v1/file" if path == "/v1/file" else "/v1/contents/{sha256}"
            assert answer.status_code == 503 and "default" in SPEC["paths"][template]["head"]["responses"]
            check_answer(SPEC["paths"][template]["head"], answer)
    finally:
        del dock.store.kind.look
