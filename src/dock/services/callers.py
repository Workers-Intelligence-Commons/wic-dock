"""Who may write: a file with one line for each caller, its name then the
sha256 of its token. The dock never holds a token itself."""

import hashlib
import hmac
from pathlib import Path

from ..domain.errors import DockSettingError
from ..domain.names import SHA256


def read_tokens(path) -> dict[str, str]:
    """{sha256 of a token: its caller's name}. Blank lines and # comments are
    skipped. A refusal names a line by its number alone: what it holds may be
    a token."""
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as error:
        raise DockSettingError(f"the tokens file {path} cannot be read: {type(error).__name__}") from None
    return _tokens(lines, f"{path}, line")


def listed_tokens(value) -> dict[str, str]:
    """The same from the lines of such a file on one line, a comma between
    them."""
    return _tokens(value.split(","), "DOCK_CALLERS, caller")


def _tokens(lines, where):
    tokens = {}
    for number, line in enumerate(lines, 1):
        fields = line.split()
        if not fields or fields[0].startswith("#"):
            continue
        if len(fields) != 2 or not SHA256.fullmatch(fields[1]):
            raise DockSettingError(f"{where} {number}: not a name then the sha256 of its token")
        if fields[1] in tokens or fields[0] in tokens.values():
            raise DockSettingError(f"{where} {number}: this name or this token is there already")
        tokens[fields[1]] = fields[0]
    return tokens


def caller(tokens, authorization) -> str | None:
    """The name of who sent that Authorization header, None when it holds no
    token of tokens."""
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer":
        return None
    sent = hashlib.sha256(token.strip().encode("utf-8", "surrogateescape")).hexdigest()
    found = None
    for known, name in tokens.items():
        if hmac.compare_digest(known, sent):
            found = name
    return found
