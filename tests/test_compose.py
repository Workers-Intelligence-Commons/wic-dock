"""compose.yaml as someone who cloned this repository alone uses it: from a copy of its files and a filled .env."""

import hashlib
import json
import os
import random
import re
import secrets
import shutil
import socket
import ssl
import subprocess
import threading
import time
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.docker

ROOT = Path(__file__).parents[1]
COPIED = ("Dockerfile", ".dockerignore", "compose.yaml", "Caddyfile", ".env.example", "pyproject.toml", "uv.lock", "README.md",
          "LICENSE", "src")
MIB = 1 << 20


def until(true, seconds=60):
    limit = time.monotonic() + seconds
    while not (found := true()):
        assert time.monotonic() < limit, "it never came"
        time.sleep(0.1)
    return found


def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as one:
        return one.getsockname()[1]


class Deployed:
    def __init__(self, folder):
        self.folder, self.name = folder, f"essai-dock-{secrets.token_hex(3)}"
        for name in COPIED:
            copy = shutil.copytree if (ROOT / name).is_dir() else shutil.copy
            copy(ROOT / name, folder / name)
        self.token, self.port, self.https = secrets.token_hex(32), free_port(), free_port()
        self.set()

    def set(self, **more):
        settings = {"DOCK_CALLERS": f"trial {hashlib.sha256(self.token.encode()).hexdigest()}", "DOCK_PORT": self.port,
                    "DOCK_NETWORK": self.name, "HTTP_PORT": free_port(), "HTTPS_PORT": self.https, **more}
        (self.folder / ".env").write_text("".join(f"{name}={value}\n" for name, value in settings.items()))

    def compose(self, *args, check=True):
        kept = {name: value for name, value in os.environ.items() if not name.startswith(("DOCK_", "DOMAIN"))
                or name == "DOCKER_HOST"}
        ended = subprocess.run(["docker", "compose", "-p", self.name, *args], cwd=self.folder, env=kept, timeout=600,
                               capture_output=True, text=True)
        assert ended.returncode == 0 or not check, ended.stderr
        return ended.stdout if check else ended

    def up(self, *args):
        self.compose("up", "-d", "--wait", *args)
        return self

    def container(self) -> dict:
        return json.loads(subprocess.run(["docker", "inspect", self.compose("ps", "-aq", "dock").strip()], check=True,
                                         capture_output=True, text=True).stdout)[0]

    def client(self, **how):
        return httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=60, trust_env=False,
                            headers={"Authorization": f"Bearer {self.token}"}, **how)

    def answers(self) -> bool:
        try:
            with self.client() as client:
                return client.get("/v1/health").status_code == 204
        except httpx.TransportError:
            return False


@pytest.fixture
def deployed(tmp_path):
    one = Deployed(tmp_path)
    yield one
    one.compose("--profile", "https", "down", "-v", "--rmi", "local", "--remove-orphans", "-t", "1", check=False)


def test_it_serves_from_a_filled_env_alone_and_keeps_its_data(deployed):
    deployed.up("--build")
    held = {f"files/{n}": random.Random(n).randbytes(n * 700_000) for n in range(1, 4)}
    with deployed.client() as client:
        for key, data in held.items():
            assert client.put("/v1/file", params={"key": key}, content=data).status_code == 200
        assert client.post("/v1/runs/r/files/log/lines?writer=w&sequence=1", content=b"one\n").status_code == 204
        assert httpx.put(f"http://127.0.0.1:{deployed.port}/v1/file?key=x", content=b"x").status_code == 401

    def all_there():
        with deployed.client() as client:
            keys = [one["key"] for one in client.get("/v1/files?prefix=files/").json()["files"]]
            return keys == sorted(held) and all(client.get("/v1/file", params={"key": key}).content == data
                                                for key, data in held.items()) and \
                client.get("/v1/runs/r/files/log").content == b"one\n"
    assert all_there()

    # what it runs as, and what it can reach
    inside = lambda *command: deployed.compose("exec", "-T", "dock", *command, check=False)
    assert inside("id", "-u").stdout.strip() == "1000"
    assert inside("touch", "/app/x").returncode != 0 and inside("touch", "/etc/x").returncode != 0
    assert re.search(r"CapEff:\s+0+\n", inside("cat", "/proc/self/status").stdout)
    found = deployed.container()
    assert {bound["HostIp"] for ports in found["HostConfig"]["PortBindings"].values() for bound in ports} == {"127.0.0.1"}

    # killed in the middle of an upload, it comes back by itself, with what it had
    def endless():
        while True:
            yield bytes(MIB)
    cut = []

    def upload():
        try:
            with deployed.client() as client:
                client.put("/v1/file?key=files/1", content=endless())
        except httpx.TransportError as error:
            cut.append(error)
    sending = threading.Thread(target=upload)
    sending.start()
    until(lambda: inside("sh", "-c", "ls -A /data/.local/incoming").stdout.strip())
    inside("python", "-c", "import os\nfor p in os.listdir('/proc'):\n"
                           " if p.isdigit() and b'serve' in open(f'/proc/{p}/cmdline','rb').read() and p != '1': os.kill(int(p), 9)")
    sending.join(60)
    assert cut
    until(deployed.answers)
    assert deployed.container()["RestartCount"] >= 1 and all_there()
    assert inside("sh", "-c", "ls -A /data/.local/incoming").stdout.strip() == ""

    # asked to stop, it ends by itself, well before Docker would kill it
    began = time.monotonic()
    deployed.compose("stop")
    assert time.monotonic() - began < 15 and deployed.container()["State"]["ExitCode"] in (0, 143)
    deployed.up()
    assert all_there()

    # built again and made anew, over the same data
    (deployed.folder / "src" / "dock" / "names.py").open("a").write("\n# changed\n")
    before = deployed.container()["Id"]
    deployed.compose("down")
    deployed.up("--build")
    assert deployed.container()["Id"] != before and all_there()

    # the token is in no layer, and neither is .env
    image = deployed.container()["Image"]
    saved = subprocess.run(["docker", "save", image], check=True, capture_output=True).stdout
    digest = hashlib.sha256(deployed.token.encode()).hexdigest().encode()
    assert deployed.token.encode() not in saved and digest not in saved
    assert inside("sh", "-c", "find / -name .env -not -path '/proc/*' 2>/dev/null").stdout == ""

    # who is taken off .env no longer writes
    old, deployed.token = deployed.token, secrets.token_hex(32)
    deployed.set()
    deployed.up()
    with deployed.client() as client:
        assert client.put("/v1/file?key=y", content=b"y").status_code == 200
        assert client.put("/v1/file?key=y", content=b"z", headers={"Authorization": f"Bearer {old}"}).status_code == 401


def test_it_says_what_env_misses(deployed):
    deployed.set(DOCK_CALLERS="")
    refused = deployed.compose("up", "-d", "--build", check=False)
    assert refused.returncode != 0 and "DOCK_CALLERS" in refused.stderr and "sha256" in refused.stderr


def test_it_keeps_its_files_in_a_folder_of_the_machine(deployed):
    data = deployed.folder / "kept"
    data.mkdir()
    data.chmod(0o777)  # for the user of the container, whichever it is on this machine
    deployed.set(DOCK_DATA=str(data))
    deployed.up("--build")
    with deployed.client() as client:
        assert client.put("/v1/file?key=a/b", content=b"x").status_code == 200
    assert (data / "a" / "b").exists()
    deployed.compose("exec", "-T", "dock", "sh", "-c", "rm -rf /data/* /data/.[!.]*")  # they are not this user's to remove


def test_with_https_a_token_crosses_the_network_encrypted_and_large_files_pass(deployed):
    deployed.compose("--profile", "https", "up", "-d", "--build", "--wait")
    unchecked = ssl.create_default_context()  # Caddy signs localhost with an authority of its own
    unchecked.check_hostname, unchecked.verify_mode = False, ssl.CERT_NONE
    data = random.Random(1).randbytes(40 * MIB)
    with httpx.Client(base_url=f"https://localhost:{deployed.https}", verify=unchecked, timeout=60, trust_env=False,
                      headers={"Authorization": f"Bearer {deployed.token}"}) as client:
        def ready():
            try:
                return client.get("/v1/health").status_code == 204
            except httpx.TransportError:
                return False
        until(ready)
        assert client.get("/v1/health").headers["service-version"]
        assert client.put("/v1/file?key=large", content=data).status_code == 200
        assert client.get("/v1/file?key=large").content == data
        ranged = client.get("/v1/file?key=large", headers={"Range": "bytes=5-9"})
        assert (ranged.status_code, ranged.content) == (206, data[5:10])
        assert client.get("/v1/file?key=none").json()["code"] == "not_found"
        for wait in (0, 1.9, 2.1, 5.1):  # past the time either side keeps a connection
            threading.Event().wait(wait)
            assert client.put("/v1/file?key=small", content=b"x").status_code == 200
        refused = client.put("/v1/file?key=large", content=data, headers={"Authorization": "Bearer no"})
        assert refused.status_code == 401
    plain = httpx.get(f"http://localhost:{(deployed.folder / '.env').read_text().split('HTTP_PORT=')[1].split()[0]}/v1/health",
                      trust_env=False)
    assert plain.status_code == 308 and plain.headers["location"].startswith("https://")
