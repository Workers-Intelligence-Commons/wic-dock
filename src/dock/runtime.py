"""What the service runs with, made from its settings: where it keeps its files,
a file:// or s3:// URL, an S3 store's keys, endpoint and region, who may write,
and its limits."""

import os
import re
from pathlib import Path
from urllib.parse import unquote, urlparse

from .adapters.bucket import Bucket
from .adapters.claim import Claim
from .adapters.folder import Folder
from .adapters.observed import Observed
from .domain.errors import DockSettingError
from .services.ahead import REQUESTS
from .services.callers import listed_tokens, read_tokens
from .services.store import RECORD_MAX, Store
from .settings import setting
from .transfers import DOWNLOADS, UPLOADS

STORE = "DOCK_STORE"
S3_SETTINGS = {"access_key_id": f"{STORE}_ACCESS_KEY_ID", "secret_access_key": f"{STORE}_SECRET_ACCESS_KEY",
               "session_token": f"{STORE}_SESSION_TOKEN", "endpoint_url": f"{STORE}_ENDPOINT_URL",
               "region": f"{STORE}_REGION"}
S3_REQUIRED = ("access_key_id", "secret_access_key")
S3_DEFAULT_REGION = "us-east-1"
RECORD = "DOCK_MAX_RECORD_BYTES"
CALLERS, TOKENS = "DOCK_CALLERS", "DOCK_TOKENS"
FILE, REQUESTS_AT_ONCE, STALL = "DOCK_MAX_FILE_BYTES", "DOCK_MAX_REQUESTS", "DOCK_STALL_SECONDS"
FILE_MAX = 1 << 40  # bytes of one file, unless the settings say otherwise
REQUESTS_MAX = 512  # requests under way at once, unless the settings say otherwise
STALLED = 300  # seconds a caller may go without sending or reading a byte, unless the settings say otherwise


def number(name, default, environ=None, env_file=".env") -> int:
    """A setting that is a whole number above 0."""
    found = setting(name, environ, env_file)
    if found is None:
        return default
    if not re.fullmatch(r"[0-9]{1,18}", found) or not int(found):
        raise DockSettingError(f"{name} is a whole number above 0, not {found!r}")
    return int(found)


def s3_settings(environ=None, env_file=".env") -> dict:
    """{name: value} of the S3 store's own settings (S3_SETTINGS).
    DockSettingError when a key of S3_REQUIRED is not set. No AWS_* setting is
    read."""
    found = {name: value for name, variable in S3_SETTINGS.items() if (value := setting(variable, environ, env_file))}
    missing = [S3_SETTINGS[name] for name in S3_REQUIRED if name not in found]
    if missing:
        raise DockSettingError(f"an s3 store needs {' and '.join(missing)} (in the environment or in .env); the dock "
                               f"reads no AWS_* setting")
    return found


def s3_client(settings, once=False):
    """A client of boto3 made from those settings alone. once: it asks once,
    and does not wait long, for a question whose answer is only good now."""
    import boto3
    from botocore.config import Config

    return boto3.Session(botocore_session=_own_session()).client(
        "s3", aws_access_key_id=settings["access_key_id"], aws_secret_access_key=settings["secret_access_key"],
        aws_session_token=settings.get("session_token"), endpoint_url=settings.get("endpoint_url"),
        region_name=settings.get("region", S3_DEFAULT_REGION),
        config=Config(
            ignore_configured_endpoint_urls=True,
            # as many open connections as parts sent, parts fetched and reads in flight at once (dock.services.ahead)
            max_pool_connections=UPLOADS + DOWNLOADS + REQUESTS,
            # a store that asks to slow down is asked again, later and later
            retries={"mode": "standard", "total_max_attempts": 1 if once else 6}, connect_timeout=5 if once else 10,
            read_timeout=10 if once else 60,
            # checksums S3 does not ask for are not understood by every other store
            request_checksum_calculation="when_required", response_checksum_validation="when_required"))


def _own_session():
    """A new botocore session that reads no AWS_* environment variable and
    no AWS configuration or credentials file (a client is built from its
    arguments alone). One per client: boto3 adds its methods to a
    session's client class once."""
    import botocore.session
    from botocore.configprovider import BOTOCORE_DEFAUT_SESSION_VARIABLES

    files = ("config_file", "credentials_file")
    return botocore.session.Session(session_vars={
        name: (config, None, os.devnull if name in files else default, convert)
        for name, (config, _variable, default, convert) in BOTOCORE_DEFAUT_SESSION_VARIABLES.items()})


def local_folder(url: str) -> Path:
    """The folder a file:// URL names."""
    parsed = urlparse(url)
    if parsed.netloc not in ("", "localhost"):
        raise DockSettingError(f"file URLs must name a local path: {url!r}")
    path = unquote(parsed.path)
    if os.name == "nt" and re.match(r"/[A-Za-z]:", path):
        path = path[1:]  # file:///C:/x -> C:/x
    return Path(path)


def default_cache() -> Path:
    """This machine's folder for the dock's own files."""
    base = os.environ.get("LOCALAPPDATA") if os.name == "nt" else os.environ.get("XDG_CACHE_HOME")
    return Path(base or Path.home() / ".cache") / "dock"


def limits() -> tuple[int, int, int]:
    """(bytes of one file, requests under way at once, seconds a caller may
    stop for)."""
    return number(FILE, FILE_MAX), number(REQUESTS_AT_ONCE, REQUESTS_MAX), number(STALL, STALLED)


def known_callers() -> dict[str, str]:
    """{sha256 of a token: its caller's name} of who may write."""
    path, callers = setting(TOKENS), setting(CALLERS)
    if (path is None) == (callers is None):
        raise DockSettingError(f"set one of {CALLERS} and {TOKENS}: who may write, as a name then the sha256 of its "
                               f"token, one after a comma or in a file with one on each line")
    return listed_tokens(callers) if path is None else read_tokens(path)


def open_store(stop, environ=None, env_file=".env") -> Store:
    """The store DOCK_STORE names, taken for this process (Store.open).
    stop: called when it turns out that another service writes in it."""
    url = setting(STORE, environ, env_file)
    if url is None:
        raise DockSettingError(f"{STORE} is not set: it says where the dock's service keeps its files, "
                               f"file:///path or s3://bucket/prefix")
    record_max = number(RECORD, RECORD_MAX, environ, env_file)
    parsed = urlparse(url)
    if parsed.scheme == "file":
        root = local_folder(url)
        store = Store(Observed(Folder(root)), root / ".local" / "incoming", record_max=record_max)
    elif parsed.scheme == "s3" and parsed.netloc:
        prefix = parsed.path.strip("/")
        settings = s3_settings(environ, env_file)
        own = default_cache() / parsed.netloc / (prefix or "_")
        kind = Bucket(s3_client(settings), parsed.netloc, prefix, asking=s3_client(settings, once=True),
                      notes=own / "uploads")
        store = Store(Observed(kind), own / "incoming", Claim(kind, own, stop), record_max)
    else:
        raise DockSettingError(f"{STORE} is file:///path or s3://bucket/prefix, not {url!r}")
    from botocore.exceptions import BotoCoreError, ClientError

    try:
        store.open()
    except (BotoCoreError, ClientError) as error:
        raise DockSettingError(f"the store {url} cannot be used with these settings: {error}") from None
    return store
