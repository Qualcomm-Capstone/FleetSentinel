"""Owned copies of Webots R2025a point clouds, without per-point Python objects.

The launcher pins R2025a. Its C WbLidarPoint layout is declared in
include/controller/c/webots/lidar_point.h. Keep the SDK's private tag access
here; offline MCAP readers must not import the native controller library.
"""
import ctypes
import sys

from simulation.webots.webots_source import LIDAR_DTYPE


class _WbLidarPoint(ctypes.Structure):
    _fields_ = [("x", ctypes.c_float), ("y", ctypes.c_float), ("z", ctypes.c_float),
                ("layer_id", ctypes.c_int), ("time", ctypes.c_float)]


_NATIVE_LAYOUT_SUPPORTED = (
    sys.byteorder == "little"
    and ctypes.sizeof(_WbLidarPoint) == LIDAR_DTYPE.itemsize
    and all(getattr(_WbLidarPoint, name).offset == LIDAR_DTYPE.fields[name][1]
            and ctypes.sizeof(kind) == LIDAR_DTYPE.fields[name][0].itemsize
            for name, kind in _WbLidarPoint._fields_)
)


def read_lidar(device):
    """Copy one enabled sensor frame before the next simulation step.

    Return independent bytes, not a view into Webots-owned memory. Preserve
    all float bits (including non-returns), layer IDs and per-point times.
    Missing frames or unsupported layouts fail instead of recording garbage.
    """
    if not _NATIVE_LAYOUT_SUPPORTED:
        raise RuntimeError("unsupported native Webots LiDAR layout")
    count = device.getNumberOfPoints()
    if count <= 0 or count != device.getNumberOfLayers() * device.getHorizontalResolution():
        raise RuntimeError("Webots LiDAR point count differs from sensor configuration")
    # Import only inside a running native controller. Lidar sets the ctypes
    # return type to POINTER(c_ubyte); do not change that shared SDK binding.
    from controller.wb import wb
    pointer = wb.wb_lidar_get_point_cloud(device._tag)
    if not pointer:
        raise RuntimeError("Webots LiDAR point cloud is unavailable")
    return ctypes.string_at(pointer, count * LIDAR_DTYPE.itemsize)
