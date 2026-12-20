import io
import json
import logging
import math
import os
import select
import stat
import sys
from contextlib import contextmanager

from ..agent.ownership import exclusive_owner
from ..collection_policy import MAX_ANOMALY_US
from ..telemetry_codec import encode_signal

MAX_LINE = 64 * 1024


def finite_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def parse_signal(line):
    item = json.loads(line)
    if not isinstance(item, dict) or type(item.get("anomaly", False)) is not bool:
        raise ValueError("invalid signal envelope")
    row = item.get("signal", item)
    if not isinstance(row, dict) or not isinstance(row["channel"], str) or not row["channel"]:
        raise ValueError("missing signal channel")
    if any(type(row[k]) is not int or not 0 <= row[k] < 2**63 for k in ("sensor_time", "log_time")):
        raise ValueError("invalid timestamp")
    if any(not isinstance(row[k], dict) for k in ("values_num", "values_vec", "values_str")):
        raise ValueError("invalid signal fields")
    if not all(map(finite_number, row["values_num"].values())):
        raise ValueError("invalid numeric value")
    for vector in row["values_vec"].values():
        if not isinstance(vector, list) or not all(map(finite_number, vector)):
            raise ValueError("invalid vector")
    if len(encode_signal(row)) > 48 * 1024:
        raise ValueError("oversized signal")
    if item.get("anomaly") and row["sensor_time"] > MAX_ANOMALY_US:
        raise ValueError("anomaly clip would exceed the timestamp range")
    return item


class JsonLines:
    def __init__(self, stream):
        self.stream = stream
        self.buffer = bytearray()
        self.eof = self.discarding = False
        self.rejected = 0

    @classmethod
    @contextmanager
    def open(cls, fifo=None):
        if fifo is None:
            yield cls(sys.stdin)
            return
        with exclusive_owner(fifo, "input FIFO"):
            with cls._pipe(fifo) as stream:
                yield cls(stream)

    @staticmethod
    @contextmanager
    def _pipe(fifo):
        try:
            os.mkfifo(fifo, 0o600)
        except FileExistsError:
            if fifo.is_symlink() or not fifo.is_fifo():
                raise ValueError("expected a named pipe")
        # 입력 장치가 다시 연결될 때까지 EOF가 반복되지 않도록 쓰기 쪽을 열어 둔다.
        fd = os.open(fifo, os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            if not stat.S_ISFIFO(os.fstat(fd).st_mode):
                raise ValueError("expected a named pipe")
            with os.fdopen(fd, "rb", closefd=False) as stream:
                yield stream
        finally:
            os.close(fd)

    @property
    def has_complete_line(self):
        return b"\n" in self.buffer

    def _read(self):
        try:
            fd = self.stream.fileno()
        except io.UnsupportedOperation:
            return self.stream.read(MAX_LINE).encode()
        if select.select([fd], [], [], 0)[0]:
            return os.read(fd, MAX_LINE)
        return None

    def _reject(self):
        self.rejected += 1
        if self.rejected == 1 or self.rejected % 100 == 0:
            logging.warning("Rejected malformed or oversized signal (total %s)", self.rejected)

    def _next_line(self, finishing):
        end = self.buffer.find(b"\n")
        if end < 0 and not finishing:
            if len(self.buffer) > MAX_LINE:
                # 너무 긴 줄은 다음 줄바꿈까지 버린다. 뒷부분만 유효한 JSON으로 읽히는 것을 막는다.
                self.discarding = True
                self.buffer.clear()
            return None
        if end < 0:
            end = len(self.buffer)
        line = self.buffer[:end]
        del self.buffer[: end + 1]
        return line

    def poll(self, samples, *, reading=True):
        """입력 큐가 가득 차면 읽기를 멈추고 아직 처리하지 못한 줄은 버퍼에 남긴다."""
        if reading and not self.eof and not samples.full() and not self.has_complete_line:
            data = self._read()
            if data == b"":
                self.eof = True
            elif data:
                self.buffer.extend(data)
        while self.buffer and not samples.full():
            line = self._next_line(finishing=self.eof or not reading)
            if line is None:
                break
            if self.discarding or len(line) > MAX_LINE:
                self.discarding = False
                self._reject()
                continue
            try:
                samples.put_nowait(parse_signal(line))
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
                self._reject()
