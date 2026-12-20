import struct
import numpy as np
import pytest
from fleetsentinel_ingest.clips.camera import RawCameraFrame, unpack


def test_lossless_camera_roundtrip_keeps_all_channels_and_owns_buffer():
    data = bytearray(np.random.default_rng(42).integers(0, 256, (32, 48, 4), dtype=np.uint8).tobytes())
    expected = bytes(data)
    frame = RawCameraFrame(data, 48, 32, 123)
    data[:] = bytes(len(data))
    decoded = unpack(frame.pack())
    assert decoded.bgra == expected
    assert decoded.image().getpixel((0, 0)) == tuple(expected[i] for i in (2, 1, 0, 3))


def test_bad_dimensions_and_truncated_payload_are_rejected():
    with pytest.raises(ValueError):
        RawCameraFrame(b"x", 100, 100, 0)
    with pytest.raises(ValueError):
        unpack(struct.pack("<4sII", b"FSB1", 2**30, 2**30) + b"x")
    with pytest.raises(ValueError):
        unpack(RawCameraFrame(bytes(400), 10, 10, 0).pack()[:-3])
