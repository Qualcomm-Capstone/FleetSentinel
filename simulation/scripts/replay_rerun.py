#!/usr/bin/env python3
"""MCAP → Rerun 재생 (P1 최종 게이트).

**MCAP 파일만 읽어서** 재생한다 — nuScenes devkit이나 원본 데이터셋을 참조하지 않는다.
이게 성립해야 "Bronze MCAP = 재생 가능한 무손실 원본"(docs/data-design.md §9.1)이
말이 된다.

재생 구성:
    world/ego                  ego 차량 자세 (신호 계층)
    world/ego/<CAM_*>          카메라 6대 (Pinhole + JPEG)
    world/ego/LIDAR_TOP        LiDAR 포인트클라우드
    world/ego/<RADAR_*>        레이더 측정점 (nuScenes PCD / Webots JSON)
    world/objects              객체 3D 박스 (글로벌 프레임)
    world/trajectory           누적 주행 궤적
    signals/*                  속도·조향각·yaw rate 시계열

사용:
    .venv/bin/python scripts/replay_rerun.py ../data/mcap/scene-0061.mcap \
        --out ../data/rrd/scene-0061.rrd
"""

from __future__ import annotations

import argparse
import math
import sys
import json
from pathlib import Path
from typing import Any, Dict, List

import numpy as np
import rerun as rr
from mcap.reader import make_reader
from mcap.records import Metadata
from mcap.stream_reader import StreamReader
from pyquaternion import Quaternion

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "edge")]

from fleetsentinel_ingest.clips.signals import SIGNAL_TOPIC
from fleetsentinel_ingest.telemetry_codec import decode_protobuf
from simulation.webots.webots_source import LIDAR_ENCODING, decode_lidar

# nuScenes 카테고리 → 색. 상위 분류 기준으로 묶는다.
CATEGORY_COLORS: Dict[str, List[int]] = {
    "vehicle": [80, 160, 255],
    "human": [255, 90, 90],
    "movable_object": [250, 200, 60],
    "static_object": [150, 150, 150],
}
DEFAULT_COLOR = [200, 200, 200]

# nuScenes LIDAR .pcd.bin = float32 (x, y, z, intensity, ring) 5개씩
LIDAR_STRIDE = 5

# nuScenes RADAR .pcd의 binary 레코드. PCD 헤더와 일치하는지 확인한 뒤 읽는다.
RADAR_FIELDS = (
    "x", "y", "z", "dyn_prop", "id", "rcs", "vx", "vy", "vx_comp", "vy_comp",
    "is_quality_valid", "ambig_state", "x_rms", "y_rms", "invalid_state", "pdh0",
    "vx_rms", "vy_rms",
)
RADAR_SIZES = (4, 4, 4, 1, 2, 4, 4, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1)
RADAR_TYPES = ("F", "F", "F", "I", "I", "F", "F", "F", "F", "F",
               "I", "I", "I", "I", "I", "I", "I", "I")
RADAR_DTYPE = np.dtype(list(zip(RADAR_FIELDS, (
    "<f4", "<f4", "<f4", "<i1", "<i2", "<f4", "<f4", "<f4", "<f4", "<f4",
    "<i1", "<i1", "<i1", "<i1", "<i1", "<i1", "<i1", "<i1",
))))


def category_color(name: str) -> List[int]:
    return CATEGORY_COLORS.get(name.split(".")[0], DEFAULT_COLOR)


def nusc_quat(q: List[float]) -> rr.Quaternion:
    """nuScenes 쿼터니언 [w,x,y,z] → Rerun [x,y,z,w]."""
    return rr.Quaternion(xyzw=[q[1], q[2], q[3], q[0]])


def decode_nuscenes_radar_pcd(payload: bytes) -> np.ndarray:
    """MCAP에 보존된 nuScenes binary PCD에서 기본 필터를 통과한 센서 좌표를 읽는다."""
    header_end = payload.find(b"DATA binary\n")
    if header_end < 0:
        raise ValueError("unsupported radar PCD: DATA binary header missing")
    body_start = header_end + len(b"DATA binary\n")
    rows = (line.split() for line in payload[:body_start].decode("ascii").splitlines())
    header = {parts[0]: parts[1:] for parts in rows if parts and not parts[0].startswith("#")}
    if (tuple(header.get("FIELDS", ())) != RADAR_FIELDS
            or tuple(map(int, header.get("SIZE", ()))) != RADAR_SIZES
            or tuple(header.get("TYPE", ())) != RADAR_TYPES
            or header.get("COUNT") != ["1"] * len(RADAR_FIELDS)):
        raise ValueError("unsupported radar PCD field layout")
    count = int(header["POINTS"][0])
    if count < 0 or int(header["WIDTH"][0]) * int(header["HEIGHT"][0]) != count:
        raise ValueError("invalid radar PCD point count")
    if len(payload) - body_start < count * RADAR_DTYPE.itemsize:
        raise ValueError("truncated radar PCD payload")
    points = np.frombuffer(payload, dtype=RADAR_DTYPE, count=count, offset=body_start)
    # nuScenes devkit의 기본 필터: 유효한 클러스터, 명확한 도플러, dyn_prop 0~6.
    valid = (np.isfinite(points["x"]) & np.isfinite(points["y"])
             & np.isfinite(points["z"]) & (points["invalid_state"] == 0)
             & (points["ambig_state"] == 3) & (points["dyn_prop"] <= 6)
             & (points["dyn_prop"] >= 0))
    return np.column_stack((points["x"][valid], points["y"][valid],
                            points["z"][valid])).astype(np.float32)


def measurements(row):
    """Map recorded source fields to the replay timeline's speed, steering and brake tracks."""
    channel, nums = row["channel"], row["values_num"]
    if channel == "fleet_status":
        return [
            ("speed", nums.get("speed_mps"), "m/s"),
            ("steering", nums.get("steering_rad"), "rad"),
            ("brake", nums.get("brake_command"), "command"),
        ]
    if channel == "vehicle_monitor":
        return [
            ("speed", nums.get("vehicle_speed"), "km/h"),
            ("steering", nums.get("steering"), "°"),
            ("brake", nums.get("brake"), "bar"),
        ]
    if channel == "steeranglefeedback":
        return [("steering", nums.get("value"), "rad")]
    if channel == "ego_pose":
        return [("speed", nums.get("speed_mps"), "m/s")]
    velocity = row["values_vec"].get("vel")
    return [("speed", math.hypot(*velocity), "m/s")] if velocity else []


def log_incident_signal(row, trajectory):
    name = row["channel"]
    numbers, vectors = row["values_num"], row["values_vec"]
    if name == "ego_pose" and "translation" in vectors and "rotation" in vectors:
        position = vectors["translation"]
        rr.log("world/ego", rr.Transform3D(translation=position, quaternion=nusc_quat(vectors["rotation"])))
        trajectory.append(position)
        if len(trajectory) > 1:
            rr.log("world/trajectory", rr.LineStrips3D([trajectory], colors=[[0, 220, 160]], radii=[0.25]))
    if name in ("ego_pose", "pose", "fleet_status", "vehicle_monitor", "steeranglefeedback"):
        for field, value, unit in measurements(row):
            if value is None:
                continue
            if field == "speed":
                rr.log("signals/speed_mps", rr.Scalars(value / 3.6 if unit == "km/h" else value))
            elif field == "steering":
                rr.log("signals/steering_rad", rr.Scalars(np.deg2rad(value) if unit == "°" else value))
            else:
                rr.log("signals/brake_bar" if unit == "bar" else "signals/brake_command", rr.Scalars(value))
    for field, value in numbers.items():
        rr.log(f"signals/context/{name}/{field}", rr.Scalars(value))
    for field in ("accel", "linear_accel", "rotation_rate"):
        for axis, value in zip("xyz", vectors.get(field, [])):
            rr.log(f"signals/context/{name}/{field}/{axis}", rr.Scalars(value))


def log_objects(objs):
    rr.log(
        "world/objects",
        rr.Boxes3D(
            centers=[[o["center_x"], o["center_y"], o["center_z"]] for o in objs],
            # nuScenes size = (width, length, height) → half_sizes (x=l, y=w, z=h)/2
            half_sizes=[
                [o["size_l"] / 2, o["size_w"] / 2, o["size_h"] / 2] for o in objs
            ],
            quaternions=[
                nusc_quat([o["rot_w"], o["rot_x"], o["rot_y"], o["rot_z"]])
                for o in objs
            ],
            colors=[category_color(o["category"]) for o in objs],
            labels=[o["category"].split(".")[-1] for o in objs],
            show_labels=False,
        ),
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="MCAP → Rerun 재생")
    ap.add_argument("mcap", type=Path)
    ap.add_argument("--out", type=Path, help="저장할 .rrd 경로 (없으면 뷰어 spawn)")
    ap.add_argument("--max-lidar-points", type=int, default=40_000)
    args = ap.parse_args()

    rr.init("FleetSentinel — sensor replay", spawn=args.out is None)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        rr.save(str(args.out))

    rr.log("world", rr.ViewCoordinates.RIGHT_HAND_Z_UP, static=True)

    stats = {"signal": 0, "perception": 0, "camera": 0, "lidar": 0, "radar": 0, "calib": 0}
    trajectory: List[List[float]] = []
    calibrations: Dict[str, Dict[str, Any]] = {}

    with args.mcap.open("rb") as fp:
        # Managed recorder segments repeat calibration in metadata, including on rotation.
        for record in StreamReader(fp).records:
            if isinstance(record, Metadata) and record.name == "fleetsentinel.raw":
                for name, value in json.loads(record.metadata.get("calibration", "{}")).items():
                    calibrations[name] = json.loads(value) if isinstance(value, str) else value
        fp.seek(0)
        reader = make_reader(fp)

        # 1) 캘리브레이션을 먼저 읽어 센서 프레임을 세운다.
        for _, _, message in reader.iter_messages(topics=["/tf/calibration"]):
            calib = json.loads(message.data)
            calibrations[calib["channel"]] = calib
        for calib in calibrations.values():
            entity = f"world/ego/{calib['channel']}"
            rr.log(
                entity,
                rr.Transform3D(
                    translation=calib["translation"], quaternion=nusc_quat(calib["rotation"])
                ),
                static=True,
            )
            intr = calib.get("camera_intrinsic") or []
            if intr and calib.get("width"):
                rr.log(
                    entity,
                    rr.Pinhole(
                        image_from_camera=np.array(intr, dtype=np.float64),
                        resolution=[calib["width"], calib["height"]],
                        camera_xyz=rr.ViewCoordinates.RDF,
                    ),
                    static=True,
                )
            stats["calib"] += 1

        # 2) 시간순 재생
        # Rerun stores one set of boxes per entity and timestamp. Protobuf
        # context carries one object per message, including simultaneous objects.
        frame_time = None
        objects = []
        for _, channel, message in reader.iter_messages():
            topic = channel.topic
            if message.log_time != frame_time:
                if objects:
                    log_objects(objects)
                    objects.clear()
                frame_time = message.log_time
                rr.set_time("sensor_time", timestamp=frame_time / 1e9)

            if topic == SIGNAL_TOPIC or topic.startswith("/signals/"):
                row = (decode_protobuf("signal", message.data) if topic == SIGNAL_TOPIC
                       else json.loads(message.data))
                log_incident_signal(row, trajectory)
                stats["signal"] += 1

            elif topic == "/vehicle/signal":
                rec = json.loads(message.data)
                pos = [rec["pos_x"], rec["pos_y"], rec["pos_z"]]
                rr.log(
                    "world/ego",
                    rr.Transform3D(
                        translation=pos,
                        quaternion=nusc_quat(
                            [rec["quat_w"], rec["quat_x"], rec["quat_y"], rec["quat_z"]]
                        ),
                    ),
                )
                trajectory.append(pos)
                if len(trajectory) > 1:
                    rr.log(
                        "world/trajectory",
                        rr.LineStrips3D([trajectory], colors=[[0, 220, 160]], radii=[0.25]),
                    )
                for key in ("speed_mps", "steering_rad", "yaw_rate"):
                    if rec.get(key) is not None:
                        rr.log(f"signals/{key}", rr.Scalars(rec[key]))
                if rec.get("lat") is not None:
                    rr.log("signals/lat", rr.Scalars(rec["lat"]))
                    rr.log("signals/lon", rr.Scalars(rec["lon"]))
                stats["signal"] += 1

            elif topic == "/context/perception":
                objects.append(decode_protobuf("perception", message.data))
                stats["perception"] += 1

            elif topic == "/perception/objects":
                batch = json.loads(message.data)["objects"]
                objects.extend(batch)
                stats["perception"] += len(batch)

            elif topic.startswith("/camera/"):
                if channel.message_encoding == "application/x-fleetsentinel-bgra-lz4":
                    from fleetsentinel_ingest.clips.camera import unpack
                    picture = rr.Image(np.asarray(unpack(message.data).image().convert("RGB")))
                else:
                    picture = rr.EncodedImage(contents=message.data,
                        media_type="image/png" if channel.message_encoding in ("image/png", "png") else "image/jpeg")
                rr.log(f"world/ego/{topic.rsplit('/', 1)[-1]}", picture)
                stats["camera"] += 1

            elif topic.startswith("/lidar/"):
                if channel.message_encoding == LIDAR_ENCODING:
                    xyz = decode_lidar(message.data)
                    xyz = xyz[np.isfinite(xyz).all(axis=1)]
                    # A fixed display color is not a fabricated intensity measurement.
                    colors = np.tile([70, 180, 255], (len(xyz), 1)).astype(np.uint8)
                else:
                    pts = np.frombuffer(message.data, dtype=np.float32)
                    usable = (pts.size // LIDAR_STRIDE) * LIDAR_STRIDE
                    cloud = pts[:usable].reshape(-1, LIDAR_STRIDE)
                    xyz, intensity = cloud[:, :3], cloud[:, 3]
                    measured = np.isfinite(intensity)
                    shade = np.clip(np.where(measured, intensity, 0) / 64.0, 0.0, 1.0)
                    colors = np.stack(
                        [40 + 215 * shade, 120 + 100 * shade, 255 - 120 * shade], axis=1
                    ).astype(np.uint8)
                    # NaN intensity in an exported Webots cloud means unavailable.
                    # This fallback affects display only, never the stored values.
                    colors[~measured] = [70, 180, 255]
                if xyz.shape[0] > args.max_lidar_points:
                    idx = np.linspace(0, xyz.shape[0] - 1, args.max_lidar_points).astype(int)
                    xyz, colors = xyz[idx], colors[idx]
                rr.log(
                    f"world/ego/{topic.rsplit('/', 1)[-1]}/points",
                    rr.Points3D(xyz, colors=colors, radii=0.04),
                )
                stats["lidar"] += 1

            elif topic.startswith("/radar/"):
                name = topic.rsplit("/", 1)[-1]
                if channel.message_encoding == "json":
                    payload = json.loads(message.data)
                    if payload.get("source") != "webots":
                        continue
                    targets = payload["targets"]
                    # Webots 레이더는 고도를 측정하지 않으므로 2D 극좌표 투영이다.
                    xyz = [[t["distance_m"] * np.cos(t["azimuth_rad"]),
                            -t["distance_m"] * np.sin(t["azimuth_rad"]), 0] for t in targets]
                    entity = f"world/ego/{name}/polar_projection"
                    xyz = np.asarray(xyz, dtype=np.float32).reshape(-1, 3)
                elif channel.message_encoding == "application/octet-stream":
                    xyz = decode_nuscenes_radar_pcd(message.data)
                    entity = f"world/ego/{name}/points"
                else:
                    continue
                rr.log(entity, rr.Points3D(xyz, colors=[255, 180, 40], radii=.2))
                rr.log(f"signals/{name}/targets", rr.Scalars(len(xyz)))
                stats["radar"] += 1

        if objects:
            log_objects(objects)

    print(f"재생 로그 완료: {args.mcap.name}")
    print(f"  캘리브레이션 {stats['calib']}채널 · 신호 {stats['signal']} · "
          f"객체 메타데이터 {stats['perception']} · 카메라 {stats['camera']} · LiDAR {stats['lidar']} · Radar {stats['radar']}")
    if args.out:
        size = args.out.stat().st_size / 1e6
        print(f"  → {args.out} ({size:.1f}MB)")
        print(f"  열기: .venv/bin/rerun {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
