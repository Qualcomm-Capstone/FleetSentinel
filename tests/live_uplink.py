"""Test-only shared uplink at the encrypted datagram boundary of the vehicle."""
import asyncio
from collections import deque
import io
import time

from PIL import Image


def moving_frames(size=(640, 360)):
    # A static preview does not fill the link. Repeat a deterministic textured sequence.
    import random
    rng = random.Random(42)
    frames = []
    for _ in range(20):
        image = Image.frombytes("L", (320, 180), rng.randbytes(320 * 180)).resize(size)
        out = io.BytesIO()
        image.save(out, "JPEG", quality=70)
        frames.append(out.getvalue())
    return frames


class Uplink:
    """A finite FIFO for SRTP/SRTCP shared by all publishers, including WHIP."""

    def __init__(self):
        self.bps = 0
        self.blackout = False
        self.only_ssrc = None
        self.limited_connection = None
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
            if self.only_ssrc is not None:
                # Bind the shaper to the ICE connection of the chosen Chrome
                # receiver. SRTP leaves the SSRC in the RTP header visible.
                if self.limited_connection is None and int.from_bytes(data[8:12], "big") == self.only_ssrc:
                    self.limited_connection = connection
                if connection is not self.limited_connection:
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
