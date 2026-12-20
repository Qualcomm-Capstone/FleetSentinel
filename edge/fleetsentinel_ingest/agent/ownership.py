"""POSIX leases for state and input paths shared by vehicle processes."""

from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import stat


@contextmanager
def exclusive_owner(path: Path, resource: str):
    # macOS does not support flock on FIFO descriptors. Keep the lock file
    # across restarts so racing processes always lock the same inode.
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = path.with_name(path.name + ".lock")
    fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError(f"invalid lock file for {resource}")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"another edge agent owns this {resource}") from exc
        yield
    finally:
        os.close(fd)
