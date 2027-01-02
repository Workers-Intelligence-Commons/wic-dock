"""Keys: which are taken, and that each names its own file whatever the others are, on every kind of store."""

import random
from urllib.parse import quote

import pytest
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule, run_state_machine_as_test

from dock.adapters.folder import Folder

TEXT, NOISE = b"a line that shrinks\n" * 60, random.Random(5).randbytes(900)


def listed(dock, prefix="") -> list[str]:
    return [one["key"] for one in dock.anyone.get("/v1/files", params={"prefix": prefix}).json()["files"]]


@pytest.mark.parametrize("first, second", [("a", "a/b"), ("a/b", "a"), ("a", "a/b/c/d"), ("a/b/c/d", "a/b"),
                                           ("a.zst/b", "a"), ("a", "a.zst/b"), ("a.zst", "a.zst/b")])
@pytest.mark.parametrize("data", [(TEXT, TEXT), (NOISE, NOISE), (TEXT, NOISE), (NOISE, TEXT), (b"", b"")],
                         ids=["shrink", "do not", "first does", "second does", "empty"])
def test_a_key_is_a_file_and_the_folder_of_others_whichever_came_first(dock, first, second, data):
    held = {first: data[0], second: data[1]}
    for key, content in held.items():
        assert dock.put(key, content).status_code == 200
    for _ in range(2):
        assert listed(dock) == sorted(held)
        for key, content in held.items():
            assert dock.get(key).content == content
            assert dock.anyone.head("/v1/file", params={"key": key}).headers["content-length"] == str(len(content))
        dock.restart()
    for gone, kept in ((first, second), (second, first)):
        assert dock.client.delete("/v1/file", params={"key": gone}).status_code == 204
        assert dock.get(gone).status_code == 404 and dock.get(kept).content == held[kept]
        assert listed(dock) == [kept]
        assert dock.put(gone, held[gone]).status_code == 200


def test_a_key_is_free_again_once_the_files_under_it_are_gone(dock):
    for content in (b"x", TEXT):
        assert dock.put("a/b/c", content).status_code == 200
        assert dock.client.delete("/v1/file", params={"key": "a/b/c"}).status_code == 204
        for key in ("a/b", "a"):
            assert dock.put(key, content).status_code == 200 and dock.get(key).content == content
        assert dock.anyone.get("/v1/folders", params={"prefix": "a/"}).json() == []
        for key in ("a/b", "a"):
            dock.client.delete("/v1/file", params={"key": key})
        assert listed(dock) == [] and dock.anyone.get("/v1/folders", params={"prefix": "a/"}).json() == []
        if isinstance(dock.kind, Folder):  # a dock whose files come and go does not fill with folders
            assert [path.name for path in dock.kind.root.iterdir() if not path.name.startswith(".")] == []


NAMES = st.sampled_from(["a", "b", "a.zst", "a-b", "a.json", "A", "_", "a.zst.zst", "-", "0"])
KEYS = st.lists(NAMES, min_size=1, max_size=3).map("/".join)
CONTENTS = st.sampled_from([b"", b"x", TEXT, NOISE]) | st.binary(max_size=40) | st.binary(min_size=1, max_size=4).map(
    lambda data: data * 200)


class Model(RuleBasedStateMachine):
    """Whatever is asked in whatever order, the dock holds what a dictionary would."""

    dock = None

    @initialize()
    def empty(self):
        self.held = {}
        for key in listed(self.dock):
            assert self.dock.client.delete("/v1/file", params={"key": key}).status_code == 204

    @rule(key=KEYS, data=CONTENTS)
    def put(self, key, data):
        assert self.dock.put(key, data).status_code == 200
        self.held[key] = data

    @rule(key=KEYS)
    def delete(self, key):
        assert self.dock.client.delete("/v1/file", params={"key": key}).status_code == 204
        self.held.pop(key, None)

    @rule(key=KEYS, first=st.integers(0, 50), length=st.integers(1, 2000))
    def get(self, key, first, length):
        answer = self.dock.get(key, Range=f"bytes={first}-{first + length - 1}")
        if key not in self.held:
            assert answer.status_code == 404
        elif first >= len(self.held[key]):
            assert answer.status_code == 416
        else:
            assert (answer.status_code, answer.content) == (206, self.held[key][first:first + length])

    @rule(prefix=KEYS | st.just(""), after=KEYS, limit=st.integers(1, 4))
    def page(self, prefix, after, limit):
        page = self.dock.anyone.get("/v1/files", params={"prefix": prefix, "after": after, "limit": limit}).json()
        wanted = sorted(key for key in self.held if key.startswith(prefix) and key > after)
        assert [one["key"] for one in page["files"]] == wanted[:limit]
        assert page["after"] == (wanted[limit - 1] if len(wanted) > limit else None)

    @rule(above=st.just("") | KEYS.map(lambda key: key + "/"))
    def folders(self, above):
        if not above:
            return
        found = self.dock.anyone.get("/v1/folders", params={"prefix": above}).json()
        assert found == sorted({key[len(above):].split("/")[0] for key in self.held
                                if key.startswith(above) and "/" in key[len(above):]})

    @rule()
    def restart(self):
        self.dock.restart()

    @invariant()
    def everything_is_there(self):
        if hasattr(self, "held"):
            assert listed(self.dock) == sorted(self.held)
            for key, data in self.held.items():
                assert self.dock.get(key).content == data


def machine_over(dock, examples, steps):
    machine = type("Model", (Model,), {"dock": dock})
    run_state_machine_as_test(machine, settings=settings(
        max_examples=examples, stateful_step_count=steps, deadline=None, database=None,
        suppress_health_check=list(HealthCheck)))


def test_any_sequence_of_requests_leaves_what_a_dictionary_would_hold(dock):
    machine_over(dock, 12, 15)


@pytest.mark.long
def test_many_long_sequences_of_requests_leave_what_a_dictionary_would_hold(dock):
    machine_over(dock, 150, 40)


@pytest.mark.parametrize("key", [
    "", "/", "/a", "a/", "a//b", ".", "..", "../a", "a/../b", "a/./b", ".hidden", "a/.self", "a/.local/x", ".dock-format",
    ".local/incoming/x", "a b", "a\\b", "a\0b", "a\nb", "a%2fb", "é", "a/b\u0000", "~", "a?b", "a#b", "C:\\x", "a:b", "*",
    "\u0661", "a//" * 100])
def test_what_is_no_key_is_refused_everywhere_and_touches_nothing(dock, key):
    dock.put("a", b"x")
    query = f"key={quote(key, safe='')}"
    for method, path in (("GET", "/v1/file"), ("PUT", "/v1/file"), ("DELETE", "/v1/file"), ("GET", "/v1/record"),
                         ("PUT", "/v1/record")):
        answer = dock.client.request(method, f"{path}?{query}", content=b"{}" if method == "PUT" else None)
        assert (answer.status_code, answer.json()["code"]) == (400, "invalid"), (method, path)
    assert dock.client.head(f"/v1/file?{query}").status_code == 404
    assert listed(dock) == ["a"] and dock.get("a").content == b"x"


@pytest.mark.parametrize("name", ["%2e%2e", "..%2fa", "a%2fb", ".a", "%00", "a%20b", "%C3%A9", "a%0d%0ab", "%"])
def test_what_is_no_name_is_refused_in_a_path(dock, name):
    for method, path in (("GET", f"/v1/runs/{name}/files"), ("GET", f"/v1/runs/r/files/{name}"),
                         ("PUT", f"/v1/runs/{name}/files/x"), ("POST", f"/v1/runs/r/files/{name}/lines?writer=w&sequence=1"),
                         ("POST", f"/v1/runs/{name}/end"), ("GET", f"/v1/results/{name}/x"),
                         ("PUT", f"/v1/results/x/{name}"), ("GET", f"/v1/contents/{name}")):
        answer = dock.client.request(method, path, content=b"x" if method != "GET" else None)
        assert answer.status_code in (400, 404) and answer.json()["code"] in ("invalid", "not_found"), (method, path)
    assert listed(dock) == [] and dock.anyone.get("/v1/runs").json() == []


def test_keys_as_long_as_promised_are_taken_and_longer_ones_say_so(dock):
    promised = "/".join(["n" * 200] * 3 + ["m" * 97])
    assert len(promised) == 700
    for data in (TEXT, NOISE):
        assert dock.put(promised, data).status_code == 200 and dock.get(promised).content == data
    assert dock.put(promised + "/x", b"x").status_code in (200, 400)
    for key in ("n" * 2000, "/".join(["n" * 200] * 30)):
        answer = dock.put(key, TEXT)
        assert (answer.status_code, answer.json()["code"]) == (400, "invalid")
        assert dock.get(key).status_code == 404 and dock.anyone.head(f"/v1/file?key={key}").status_code == 404
        assert dock.client.delete("/v1/file", params={"key": key}).status_code == 204
        page = dock.anyone.get("/v1/files", params={"prefix": key + "/", "limit": 5})
        assert page.json() == {"files": [], "after": None}
        assert dock.anyone.get("/v1/folders", params={"prefix": key + "/"}).json() == []
        assert dock.anyone.get("/v1/files", params={"prefix": "n", "after": "a" + key}).json()["files"]


def test_a_content_keeps_the_bytes_its_name_says(dock):
    from hashlib import sha256

    name = sha256(TEXT).hexdigest()
    key = f"cache/files/{name}"
    assert dock.client.put(f"/v1/contents/{name}", content=TEXT).status_code == 200
    refused = dock.put(key, b"other")
    assert (refused.status_code, refused.json()["code"]) == (422, "digest_mismatch")
    assert dock.put(key, b"other", sha256=sha256(b"other").hexdigest()).status_code == 422
    assert dock.client.put("/v1/record", params={"key": key}, json={"a": 1}).json()["code"] == "invalid"
    assert dock.client.put(f"/v1/results/files/{name}", content=b"other").json()["code"] == "invalid"
    assert dock.anyone.get(f"/v1/contents/{name}").content == TEXT
    assert dock.put(key, TEXT).status_code == 200  # as a file, the right bytes
