"""Test-only shared uplink at the encrypted datagram boundary of the vehicle."""
import asyncio
from collections import deque
import io
import time

from PIL import Image


def moving_frames():
    # A static preview does not fill the link. Repeat a deterministic textured sequence.
    import random
    rng = random.Random(42)
    frames = []
    for _ in range(20):
        image = Image.frombytes("L", (320, 180), rng.randbytes(320 * 180)).resize((640, 360))
        out = io.BytesIO()
        image.save(out, "JPEG", quality=70)
        frames.append(out.getvalue())
    return frames


class Uplink:
    """A finite FIFO for SRTP/SRTCP shared by all publishers, including WHIP."""

    def __init__(self):
        self.bps = 0
        self.blackout = False
        self.queue = deque()
        self.sent = self.dropped = self.offered = 0
        self.running = False

    def install(self, patch):
        from aioice import Connection
        original = Connection.sendto

        async def drain():
            try:
                while self.queue:
                    due, connection, data, component = self.queue[0]
                    await asyncio.sleep(max(0, due - time.monotonic()))
                    self.queue.popleft()
                    try:
                        await original(connection, data, component)
                        self.sent += len(data)
                    except ConnectionError:
                        pass  # Peer was retired during handover.
            finally:
                self.running = False

        async def send(connection, data, component):
            if not data or data[0] >> 6 != 2:  # Do not shape ICE/DTLS setup.
                return await original(connection, data, component)
            self.offered += len(data)
            if self.blackout:
                self.dropped += len(data)
                return
            if not self.bps and not self.queue:
                await original(connection, data, component)
                self.sent += len(data)
                return
            now = time.monotonic()
            tail = self.queue[-1][0] if self.queue else now
            due = max(tail, now) + (8 * len(data) / self.bps if self.bps else 0)
            if due - now > .55:
                self.dropped += len(data)
                return
            self.queue.append((due, connection, data, component))
            if not self.running:
                self.running = True
                self.worker = asyncio.create_task(drain())

        patch.setattr(Connection, "sendto", send)
