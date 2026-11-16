"""Lossless, independent BGRA records; no image encoder in sensor acquisition.

Header: FSB1 + width/height (u32 little endian), followed by an LZ4 block.
Each message is independently decodable for arbitrary MCAP time-range exports.
"""
from dataclasses import dataclass
import struct
import lz4.block
from PIL import Image

ENCODING = "application/x-fleetsentinel-bgra-lz4"
MAX_PIXELS = 4096 * 4096

@dataclass(frozen=True)
class RawCameraFrame:
    bgra: bytes
    width: int
    height: int
    captured_wall_us: int

    def __post_init__(self):
        if not 0 < self.width * self.height <= MAX_PIXELS or min(self.width, self.height) <= 0:
            raise ValueError("invalid raw camera dimensions")
        if len(self.bgra) != self.width * self.height * 4:
            raise ValueError("invalid raw camera buffer size")
        object.__setattr__(self, "bgra", bytes(self.bgra))

    def image(self):
        return Image.frombytes("RGBA", (self.width, self.height), self.bgra, "raw", "BGRA")

    def pack(self):
        return struct.pack("<4sII", b"FSB1", self.width, self.height) + lz4.block.compress(
            self.bgra, store_size=False)


def unpack(data):
    if len(data) < 13:
        raise ValueError("truncated raw camera record")
    magic, width, height = struct.unpack("<4sII", data[:12])
    if magic != b"FSB1" or min(width, height) <= 0 or width * height > MAX_PIXELS:
        raise ValueError("invalid raw camera header")
    try:
        bgra = lz4.block.decompress(data[12:], uncompressed_size=width * height * 4)
    except lz4.block.LZ4BlockError as exc:
        raise ValueError("corrupt raw camera record") from exc
    return RawCameraFrame(bgra, width, height, 0)
