"""The sha256 of a local file, writes that are on the disk when they return,
and a lock the operating system holds on a file for one process."""

import contextlib
import errno
import hashlib
import os
from pathlib import Path


def sha256_file(path) -> str:
    with open(path, "rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def sync_file(path):
    """Put a file's bytes on the disk, not only in the system's memory."""
    with open(path, "rb+") as file:
        os.fsync(file.fileno())


def sync_folder(folder: Path):
    """Put a folder's list of names on the disk, so a new file's name survives
    a power cut. Nothing for a folder that is gone. Windows cannot open a
    folder this way: there, only the files themselves are synced."""
    if os.name == "nt":
        return
    with contextlib.suppress(FileNotFoundError):
        fd = os.open(folder, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def lock_file(path) -> int | None:
    """An open descriptor of path (created when missing), locked for this
    process, None while another process holds it. The system releases it when
    the process ends, crash included."""
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        os.close(descriptor)
        if error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLOCK):
            return None
        raise
    return descriptor


def unlock_file(descriptor: int):
    """Release a lock_file lock and close its descriptor."""
    try:
        if os.name == "nt":
            import msvcrt
            os.lseek(descriptor, 0, os.SEEK_SET)
            msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)
