"""Native frame parity, buffer ownership and invalid-frame regressions."""
import ctypes
import struct
import sys
from types import SimpleNamespace

import numpy as np
import pytest

from fleetsentinel_ingest import webots_lidar
from fleetsentinel_ingest.webots_source import LIDAR_DTYPE, decode_lidar, encode_lidar


def sensor(monkeypatch, payload, *, count=2, null=False):
    buffer = ctypes.create_string_buffer(payload)
    calls = []

    def get_cloud(tag):
        calls.append(tag)
        return ctypes.POINTER(ctypes.c_ubyte)() if null else ctypes.cast(buffer, ctypes.POINTER(ctypes.c_ubyte))

    monkeypatch.setitem(sys.modules, "controller.wb", SimpleNamespace(
        wb=SimpleNamespace(wb_lidar_get_point_cloud=get_cloud)))
    device = SimpleNamespace(_tag=7, getNumberOfPoints=lambda: count,
                             getNumberOfLayers=lambda: 2, getHorizontalResolution=lambda: 1)
    return device, buffer, calls


def test_native_frame_matches_existing_encoder_and_owns_memory(monkeypatch):
    points = [SimpleNamespace(x=1.25, y=-2., z=-0., layer=0, time=1.5),
              SimpleNamespace(x=float("inf"), y=-float("inf"), z=float("nan"), layer=1, time=1.75)]
    expected = encode_lidar(points)
    device, buffer, calls = sensor(monkeypatch, expected)
    data = webots_lidar.read_lidar(device)
    assert data == expected
    assert calls == [7]
    ctypes.memset(buffer, 0, len(expected))  # Webots can reuse its memory next step.
    assert data == expected
    raw = np.frombuffer(data, dtype=LIDAR_DTYPE)
    assert raw['layer_id'].tolist() == [0, 1]
    assert raw['time'].tolist() == [1.5, 1.75]
    assert np.signbit(decode_lidar(data)[0, 2])
    assert np.isnan(decode_lidar(data)[1, 2])


def test_native_frame_preserves_nan_payload_bits(monkeypatch):
    payload = struct.pack('<IIiif', 0x7FC00042, 0xFF800000, 0, 0, 2.5) * 2
    device, _, _ = sensor(monkeypatch, payload)
    assert webots_lidar.read_lidar(device) == payload


@pytest.mark.parametrize('count', [0, -1, 1, 3])
def test_invalid_point_count_rejected_before_memory_access(monkeypatch, count):
    device, _, calls = sensor(monkeypatch, bytes(40), count=count)
    with pytest.raises(RuntimeError, match='point count'):
        webots_lidar.read_lidar(device)
    assert calls == []


def test_missing_frame_rejected(monkeypatch):
    device, _, _ = sensor(monkeypatch, bytes(40), null=True)
    with pytest.raises(RuntimeError, match='unavailable'):
        webots_lidar.read_lidar(device)


def test_unsupported_native_layout_rejected_before_memory_access(monkeypatch):
    device, _, calls = sensor(monkeypatch, bytes(40))
    monkeypatch.setattr(webots_lidar, '_NATIVE_LAYOUT_SUPPORTED', False)
    with pytest.raises(RuntimeError, match='layout'):
        webots_lidar.read_lidar(device)
    assert calls == []
