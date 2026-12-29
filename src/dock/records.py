"""The bytes of a JSON record as the dock stores it: its fields, and in `check`
the sha256 of the others."""

import hashlib
import json

from .errors import CorruptFile, Invalid, RecordTooLarge

CHECK = "check"
_FORM = json.JSONEncoder(ensure_ascii=False, sort_keys=True, indent=1)


def _bytes(record: dict) -> bytes:
    return _FORM.encode(record).encode("utf-8", "surrogatepass")


def sealed(record: dict, most: int) -> tuple[dict, bytes]:
    """The record with its check, whatever check it came with, and its bytes.
    RecordTooLarge when they are more than most, before they are all made: on
    lines of their own and indented, values can take many times the bytes they
    came in."""
    record = {name: value for name, value in record.items() if name != CHECK}
    size = len(CHECK) + 72  # what the check adds, at least
    try:
        for piece in _FORM.iterencode(record):
            size += len(piece)  # characters, of a byte or more each
            if size > most:
                raise RecordTooLarge(f"the record takes more than the {most} bytes one may have")
    except RecursionError:
        raise Invalid("the record holds values too deep in one another") from None
    record[CHECK] = hashlib.sha256(_bytes(record)).hexdigest()
    data = _bytes(record)
    if len(data) > most:
        raise RecordTooLarge(f"the record takes {len(data)} bytes, more than the {most} one may have")
    return record, data


def opened(key: str, data: bytes) -> dict:
    """The record those bytes hold. CorruptFile when they are not one, or do
    not match its check."""
    try:
        record = json.loads(data)
        check = record.pop(CHECK)
    except (ValueError, KeyError, TypeError, AttributeError):
        raise CorruptFile(f"{key} is not a record") from None
    if hashlib.sha256(_bytes(record)).hexdigest() != check:
        raise CorruptFile(f"{key} does not match its check")
    record[CHECK] = check
    return record
