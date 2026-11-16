"""Webots R2025a sensors with explicit units, frames and documented raw encodings.

Webots imports stay in the controller process. This module is also usable by
offline MCAP readers without installing the simulator.
"""
from dataclasses import dataclass
import io
import json
import math

import numpy as np
from PIL import Image
from pyquaternion import Quaternion

LIDAR_ENCODING = "application/x-webots-lidar"
LIDAR_DTYPE = np.dtype([("x", "<f4"), ("y", "<f4"), ("z", "<f4"),
                        ("layer_id", "<i4"), ("time", "<f4")])
LIDAR_METADATA = {"source": "webots", "frame": "sensor_flu", "length_unit": "m",
                  "layout": "x:f32le,y:f32le,z:f32le,layer_id:i32le,time:f32le",
                  "time_unit": "simulation_seconds", "missing_return": "non-finite xyz",
                  "intensity": "unavailable"}


@dataclass(frozen=True)
class Scenario:
    drive_seconds: float = 8
    brake_seconds: float = 5
    resume_seconds: float = 8
    speed_kmh: float = 20

    def __post_init__(self):
        if any(not math.isfinite(x) or x < 0.1 for x in (
                self.drive_seconds, self.brake_seconds, self.resume_seconds)):
            raise ValueError("scenario phases must be finite and at least 0.1 seconds")
        if not math.isfinite(self.speed_kmh) or not 1 <= self.speed_kmh <= 30:
            raise ValueError("demo speed must be between 1 and 30 km/h")
        if any(abs(x / .05 - round(x / .05)) > 1e-6 for x in (
                self.drive_seconds, self.brake_seconds, self.resume_seconds)):
            raise ValueError("scenario phases must be multiples of 0.05 seconds")
        if self.duration * self.speed_kmh / 3.6 > 180:
            raise ValueError("scenario exceeds the demo road length")

    @property
    def duration(self):
        return self.drive_seconds + self.brake_seconds + self.resume_seconds

    def phase(self, elapsed):
        if elapsed < self.drive_seconds:
            return "drive"
        return "brake" if elapsed < self.drive_seconds + self.brake_seconds else "resume"


def signal_rows(*, scene_id, stamp, phase, gps, speed, acceleration, gyro, rpy, position):
    values = [*gps, speed, *acceleration, *gyro, *rpy, *position]
    if not all(math.isfinite(v) for v in values):
        raise ValueError("non-finite Webots motion measurement")
    if not -90 <= gps[0] <= 90 or not -180 <= gps[1] <= 180 or speed < 0:
        raise ValueError("invalid Webots WGS84 or speed")
    common = {"source": "webots", "location": "webots:fleet_sensors",
              "scenario_phase": phase}

    def row(channel, nums, vecs, strings):
        return dict(scene_id=scene_id, channel=channel, sensor_time=stamp, log_time=stamp,
                    values_num=nums, values_vec=vecs, values_str=common | strings)

    return [
        row("ego_pose", {"lat": gps[0], "lon": gps[1], "altitude_m": gps[2], "speed_mps": speed},
            {"webots_position": position}, {"coordinate_reference": "wgs84", "local_frame": "enu",
                                            "position_origin": "simulation_ground_truth"}),
        row("ms_imu", {}, {"linear_accel": acceleration, "rotation_rate": gyro, "roll_pitch_yaw": rpy},
            {"local_frame": "sensor_flu", "acceleration_unit": "m/s^2",
             "acceleration_kind": "specific_force_including_gravity_response", "angular_velocity_unit": "rad/s"}),
        row("fleet_status", {"speed_mps": speed, "mission_active": 1.0,
                             "planned_stop": float(phase == "brake"), "sensor_healthy": 1.0}, {},
            {"mission_id": scene_id, "monitor_origin": "simulation_scenario"}),
    ]


def encode_camera(bgra, width, height, encoding="image/png"):
    if len(bgra) != width * height * 4:
        raise ValueError("camera buffer size differs from configured resolution")
    image = Image.frombytes("RGBA", (width, height), bytes(bgra), "raw", "BGRA")
    output = io.BytesIO()
    if encoding == "image/jpeg":
        image.convert("RGB").save(output, format="JPEG", quality=90)
    elif encoding == "image/png":
        image.save(output, format="PNG")
    else:
        raise ValueError("unsupported camera encoding")
    return output.getvalue()


def encode_radar(targets):
    """Keep measured polar values; power is NOT radar cross section (RCS).

R2025a Python names the power member receiver_power. Radial velocity is
not a full vx/vy vector; no synthetic Cartesian velocity or quality flags.
"""
    values = []
    for target in targets:
        row = dict(distance_m=target.distance, azimuth_rad=target.azimuth,
                   radial_speed_mps=target.speed, received_power_dbm=target.receiver_power)
        if not all(math.isfinite(v) for v in row.values()) or target.distance < 0:
            raise ValueError(f"invalid Webots radar measurement: {row}")
        values.append(row)
    return json.dumps(dict(source="webots", frame="sensor_flu", azimuth_positive="right", targets=values,
                           unavailable_fields=["elevation", "rcs", "vx", "vy", "vx_comp", "vy_comp",
                                               "dyn_prop", "ambiguity_state", "invalid_state", "rms"]),
                      allow_nan=False).encode()


def encode_lidar(points):
    # Preserve non-returns, layer IDs and per-point times; never invent intensity.
    return np.array([(p.x, p.y, p.z, p.layer, p.time) for p in points], dtype=LIDAR_DTYPE).tobytes()


def decode_lidar(data):
    if len(data) % LIDAR_DTYPE.itemsize:
        raise ValueError("truncated Webots point cloud")
    cloud = np.frombuffer(data, dtype=LIDAR_DTYPE)
    return np.column_stack([cloud[k] for k in ("x", "y", "z")])


def calibration(channel, pose, *, width=None, height=None, fov=None):
    """Device FLU -> vehicle FLU. Cameras are stored as optical RDF for Rerun."""
    matrix = np.asarray(pose, dtype=float).reshape(4, 4)
    rotation = matrix[:3, :3]
    if width is not None:
        rotation = rotation @ np.array([[0, 0, 1], [-1, 0, 0], [0, -1, 0]])
    result = dict(channel=channel, source="webots", translation=matrix[:3, 3].tolist(),
                  rotation=Quaternion(matrix=rotation, atol=1e-6).elements.tolist(),
                  frame="optical_rdf" if width is not None else "sensor_flu")
    if width is not None:
        focal = width / (2 * math.tan(fov / 2))
        result.update(width=width, height=height,
                      camera_intrinsic=[[focal, 0, width / 2], [0, focal, height / 2], [0, 0, 1]])
    return result
