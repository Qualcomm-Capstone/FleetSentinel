import fcntl
import os
import stat
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def exclusive_owner(path: Path, resource: str):
    # macOS는 FIFO를 직접 잠글 수 없다. 재시작해도 같은 파일을 잠그도록 잠금 파일을 남긴다.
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
