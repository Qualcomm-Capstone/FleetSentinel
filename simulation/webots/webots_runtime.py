"""Native Webots controller: measured motion, durable signals and raw MCAP."""

from contextlib import ExitStack
import json
import hashlib
import time
import uuid

import numpy as np
from pyquaternion import Quaternion

from fleetsentinel_ingest.agent.application import EdgeAgent
from fleetsentinel_ingest.agent.config import AgentConfig, MqttSettings, LiveSettings, RawSettings
from fleetsentinel_ingest.collection_policy import Policy
from fleetsentinel_ingest.clips.recorder import RawRecorder
from simulation.webots.webots_source import (
    LIDAR_METADATA,
    Scenario,
    calibration,
    decode_lidar,
    encode_camera,
    encode_radar,
    signal_rows,
)
from simulation.webots.webots_rig import SampleClock, TARGETS, profile_spec
from simulation.webots.webots_lidar import read_lidar
from fleetsentinel_ingest.clips.camera import RawCameraFrame, ENCODING as RAW_CAMERA_ENCODING


def agent_config(args):
    mqtt = (
        None if args.record_only else MqttSettings.for_vehicle(args.host, args.port, args.pki, args.vehicle)
    )
    media_url = getattr(args, "media_url", None) if mqtt else None
    upload = bool(media_url and args.object_ca)
    return AgentConfig(
        args.vehicle,
        args.state_dir / f"{args.vehicle}.sqlite",
        Policy(channel_intervals_ms={"raw": 10_000}, channels=("ego_pose", "ms_imu", "fleet_status")),
        mqtt,
        raw=RawSettings(
            args.state_dir / "raw",
            max_bytes=args.raw_max_bytes,
            incident_max_bytes=getattr(args, "raw_incident_max_bytes", None),
            upload=upload,
            object_ca=getattr(args, "object_ca", None),
        ),
        live=(
            LiveSettings(
                media_url,
                getattr(args, "signaling_url", None),
                source_clock="simulation",
                encoder_backend="videotoolbox",
                exports=upload,
            )
            if media_url
            else None
        ),
    )


def configure_sensors(driver, args):
    specs = profile_spec(args.profile)
    if getattr(args, "camera_recording", "bgra-lz4") == "bgra-lz4":
        for spec in specs.values():
            if spec["kind"] == "camera":
                spec["encoding"] = RAW_CAMERA_ENCODING
    motion_names = ("gps", "accelerometer", "gyro", "orientation")
    devices = {name: driver.getDevice(name) for name in (*motion_names, *specs)}
    for name, device in devices.items():
        if device is None:
            raise RuntimeError(f"missing Webots sensor: {name}")
        if name in motion_names:
            device.enable(50)
        elif specs[name]["kind"] == "radar":
            # R2025a derives speed using the previous sampling interval.
            # Keep its internal interval constant; emit fresh samples at 13Hz.
            device.enable(10)
    gps, lidar = devices["gps"], devices["LIDAR_TOP"]
    lidar.enablePointCloud()
    if gps.getCoordinateSystem() != gps.WGS84 or driver.getBasicTimeStep() != 10:
        raise RuntimeError("world must use WGS84 GPS and 10 ms physics")
    validate_devices(specs, devices, args)
    return specs, devices


def validate_devices(specs, devices, args):
    for name, spec in specs.items():
        device = devices[name]
        if spec["kind"] == "camera":
            if (device.getWidth(), device.getHeight()) != (spec["width"], spec["height"]):
                raise RuntimeError(f"camera resolution mismatch: {name}")
        elif spec["kind"] == "lidar":
            if (device.getNumberOfLayers(), device.getHorizontalResolution()) != (
                spec["layers"],
                spec["horizontal_resolution"],
            ):
                raise RuntimeError("LiDAR configuration mismatch")
            if args.profile == "nuscenes" and abs(device.getFrequency() - 20) > 1e-6:
                raise RuntimeError("LiDAR rotation must be 20 Hz")
        elif device.getMaxRange() != 250:
            raise RuntimeError("radar range mismatch")


def sensor_calibrations(driver, ego, specs, devices):
    calibs = {}
    for name, spec in specs.items():
        pose = driver.getFromDef(name).getPose(ego)
        device = devices[name]
        kwargs = (
            dict(width=device.getWidth(), height=device.getHeight(), fov=device.getFov())
            if spec["kind"] == "camera"
            else {}
        )
        calibs[name] = calibration(name, pose, **kwargs) | {
            "capture": spec,
            "extrinsics_origin": "synthetic_tesla_rig_not_nuscenes_renault",
        }
    return calibs


def capture_surfaces(driver):
    # Record the actual world's surface geometry, not a made-up map mask.
    surfaces = {}
    for name in ("FLEET_GROUND", "FLEET_ROAD"):
        node = driver.getFromDef(name)
        if node is None or not np.allclose(np.array(node.getOrientation()).reshape(3, 3), np.eye(3)):
            raise RuntimeError("dataset map capture requires the axis-aligned demo surfaces")
        shape = node.getField("boundingObject").getSFNode()
        surfaces[name] = dict(center=node.getPosition(), size=shape.getField("size").getSFVec3f())
    return surfaces


class SensorCapture:
    """Sample raw sensors on independent clocks without changing the physics step."""

    def __init__(self, args, specs, devices, recorder, live):
        self.args = args
        self.specs = specs
        self.devices = devices
        self.recorder = recorder
        self.live = live
        self.sensor_counts = {name: 0 for name in self.specs}
        self.camera_hashes = {
            name: hashlib.sha256() for name, spec in self.specs.items() if spec["kind"] == "camera"
        }
        self.radar_targets = {name: 0 for name, spec in self.specs.items() if spec["kind"] == "radar"}
        self.clocks = {name: SampleClock(spec["hz"]) for name, spec in self.specs.items()}
        for name, clock in self.clocks.items():
            if self.specs[name]["kind"] != "radar":
                self.devices[name].enable(clock.due_tick * 10)
        self.finite_min = None

    def capture(self, tick, stamp, counts):
        for name, clock in self.clocks.items():
            if tick != clock.due_tick:
                continue
            device, spec = self.devices[name], self.specs[name]
            kind = spec["kind"]
            metadata = {
                "source": "webots",
                "nominal_hz": str(spec["hz"]),
                "clock": "simulation",
                "sampling_quantization_ms": "10",
                "frame": "sensor_flu",
            }
            if kind == "camera":
                data = self._camera(name, device, spec, stamp, metadata)
            elif kind == "lidar":
                data = read_lidar(device)
                valid = int(np.isfinite(decode_lidar(data)).all(axis=1).sum())
                self.finite_min = valid if self.finite_min is None else min(self.finite_min, valid)
                metadata.update(
                    LIDAR_METADATA
                    | {
                        "layers": str(device.getNumberOfLayers()),
                        "horizontal_resolution": str(device.getHorizontalResolution()),
                    }
                )
            else:
                targets = device.getTargets()
                self.radar_targets[name] += len(targets)
                data = encode_radar(targets)
                metadata.update(internal_sampling_ms="10", azimuth_positive="right")
            self.recorder.append(
                stamp, f"/{kind}/{name}", data, message_encoding=spec["encoding"], channel_metadata=metadata
            )
            self.sensor_counts[name] += 1
            counts[kind] += 1
            period = clock.advance()
            if kind != "radar":
                device.enable(period)

    def _camera(self, name, device, spec, stamp, metadata):
        # Wall acquisition time is separate from simulation time used by MCAP/save anchors.
        captured_wall_us = time.time_ns() // 1000
        camera_frame = RawCameraFrame(
            device.getImage(), device.getWidth(), device.getHeight(), captured_wall_us
        )
        self.camera_hashes[name].update(camera_frame.bgra)
        if self.live is not None:
            self.live.offer(name, stamp, camera_frame)
        data = (
            camera_frame.pack()
            if spec["encoding"] == RAW_CAMERA_ENCODING
            else encode_camera(camera_frame.bgra, camera_frame.width, camera_frame.height, spec["encoding"])
        )
        metadata["frame"] = "optical_rdf"
        if spec["encoding"] == "image/jpeg":
            metadata["jpeg_quality"] = "90"
        if self.sensor_counts[name] == 0 and spec["encoding"] != RAW_CAMERA_ENCODING:
            suffix = ".jpg" if spec["encoding"] == "image/jpeg" else ".png"
            (self.args.state_dir / (name + "-first" + suffix)).write_bytes(data)
            if self.args.profile == "basic":
                (self.args.state_dir / "camera-first.png").write_bytes(data)
        return data


def record_ground_truth(driver, tick, scene, stamp, recorder):
    objects = []
    for name, _ in TARGETS:
        target = driver.getFromDef(name)
        position = target.getPosition()
        quat = Quaternion(matrix=np.array(target.getOrientation()).reshape(3, 3)).elements
        objects.append(
            dict(
                instance_id=name,
                category="vehicle.car",
                source="simulation_ground_truth",
                center_x=position[0],
                center_y=position[1],
                center_z=position[2],
                size_l=4.4,
                size_w=1.8,
                size_h=1.4,
                rot_w=quat[0],
                rot_x=quat[1],
                rot_y=quat[2],
                rot_z=quat[3],
            )
        )
    payload = dict(
        sample_id=f"{scene}-{tick}",
        sensor_time=stamp,
        source="webots",
        annotation_origin="simulation_ground_truth",
        objects=objects,
    )
    recorder.append(stamp, "/perception/objects", json.dumps(payload).encode(), message_encoding="json")


def run_controller(args):
    from vehicle import Driver

    scenario = Scenario(args.drive_seconds, args.brake_seconds, args.resume_seconds, args.speed_kmh)
    driver = Driver()
    success = False
    try:
        with ExitStack() as stack:
            lock_path = args.state_dir / "controller.lock"
            lock = stack.enter_context(lock_path.open("x"))
            stack.callback(lock_path.unlink)
            lock.write("Webots owns this state. Remove only after the controller exits.\n")
            lock.flush()
            # A simulated camera can advance faster than wall time.
            recorded_until_us = 0
            agent = stack.enter_context(
                EdgeAgent.open(
                    agent_config(args),
                    capture_end_us=lambda: recorded_until_us,
                    source_context={"source": "webots", "perception_source": "simulation_ground_truth"},
                )
            )
            store, raw, live = agent.store, agent.raw, agent.live
            exports, uploader = agent.exports, agent.uploader
            runtime = None if args.record_only else agent.runtime

            def service():
                if runtime:
                    agent.tick()

            def admitted():
                deadline = time.monotonic() + args.drain_timeout
                while runtime and runtime.unadmitted:
                    service()
                    if time.monotonic() > deadline:
                        raise TimeoutError("Webots input admission timed out; durable outbox retained")
                    time.sleep(0.002)

            specs, devices = configure_sensors(driver, args)
            gps = devices["gps"]

            def step():
                service()
                if driver.step() == -1:
                    raise RuntimeError("Webots stopped before scenario completion")

            # Settle suspension before enabling the raw sensors. Their clocks then
            # share an explicit origin; no warm-up frame is reused as a new sample.
            driver.setCruisingSpeed(0)
            driver.setBrakeIntensity(1)
            ego_rcs = None
            if args.profile == "nuscenes":
                ego_rcs = driver.getSelf().getField("radarCrossSection")
                if ego_rcs is None:
                    raise RuntimeError("ego model must expose radarCrossSection")
            for _ in range(100):
                step()
            if ego_rcs is not None and ego_rcs.getSFFloat() != 0.0:
                raise RuntimeError("could not disable ego radar self-echo")
            ego = driver.getSelf()
            calibs = sensor_calibrations(driver, ego, specs, devices)
            scene = "webots-" + uuid.uuid4().hex
            recorder = RawRecorder(raw, scene_id=scene, calibration=calibs, rotation_us=5_000_000)
            stack.callback(recorder.close)
            epoch = time.time_ns() // 1000
            origin = driver.getTime()
            surfaces = capture_surfaces(driver)
            started = time.monotonic()
            start_position = ego.getPosition()
            speeds = {p: [] for p in ("drive", "brake", "resume")}
            counts = {"signal": 0, "camera": 0, "lidar": 0, "radar": 0, "ground_truth": 0}
            capture = SensorCapture(args, specs, devices, recorder, live)
            max_lag = 0
            last_phase = None
            for tick in range(1, round(scenario.duration * 100) + 1):
                admitted()  # Pause physics while the existing signal outbox applies backpressure.
                phase = scenario.phase((tick - 1) * 0.01 + 1e-9)
                if phase != last_phase:
                    driver.setCruisingSpeed(0 if phase == "brake" else scenario.speed_kmh)
                    driver.setBrakeIntensity(1 if phase == "brake" else 0)
                    last_phase = phase
                step()
                elapsed = driver.getTime() - origin
                if abs(elapsed - tick * 0.01) > 1e-6:
                    raise RuntimeError("Webots simulation clock changed")
                stamp = epoch + tick * 10_000
                if tick == 1:
                    recorder.append(
                        stamp,
                        "/simulation/map",
                        json.dumps(
                            dict(
                                source="simulation_ground_truth", timeline_origin_us=epoch, surfaces=surfaces
                            )
                        ).encode(),
                        message_encoding="json",
                    )
                # Raw camera/radar instants do not coincide with the 20 Hz signal.
                # Save exact physics poses so an exporter never has to invent or
                # interpolate the sensor's ego_pose.
                position = ego.getPosition()
                quat = Quaternion(matrix=np.array(ego.getOrientation()).reshape(3, 3), atol=1e-6).elements
                recorder.append(
                    stamp,
                    "/simulation/ego_pose",
                    json.dumps(
                        dict(source="simulation_ground_truth", translation=position, rotation=quat.tolist())
                    ).encode(),
                    message_encoding="json",
                )
                if tick % 5 == 0:
                    position, gps_values = ego.getPosition(), gps.getValues()
                    speed = gps.getSpeed()  # Ground speed, NOT wheel speed (which can slip).
                    gyro = devices["gyro"].getValues()
                    rows = signal_rows(
                        scene_id=scene,
                        stamp=stamp,
                        phase=phase,
                        gps=gps_values,
                        speed=speed,
                        acceleration=devices["accelerometer"].getValues(),
                        gyro=gyro,
                        rpy=devices["orientation"].getRollPitchYaw(),
                        position=position,
                    )
                    monitor = next(row for row in rows if row["channel"] == "fleet_status")
                    monitor["values_num"].update(
                        steering_rad=driver.getSteeringAngle(), brake_command=float(phase == "brake")
                    )
                    speeds[phase].append(speed)
                    if runtime:
                        for row in rows:
                            runtime.samples.put_nowait(row)
                        service()
                        admitted()
                    for row in rows:
                        recorder.append(
                            stamp,
                            "/signals/" + row["channel"],
                            json.dumps(row).encode(),
                            message_encoding="json",
                        )
                    quat = Quaternion(matrix=np.array(ego.getOrientation()).reshape(3, 3), atol=1e-6).elements
                    pose = dict(
                        scene_id=scene,
                        source="webots",
                        pose_origin="simulation_ground_truth",
                        pos_x=position[0],
                        pos_y=position[1],
                        pos_z=position[2],
                        quat_w=quat[0],
                        quat_x=quat[1],
                        quat_y=quat[2],
                        quat_z=quat[3],
                        lat=gps_values[0],
                        lon=gps_values[1],
                        speed_mps=speed,
                        yaw_rate=gyro[2],
                        steering_rad=driver.getSteeringAngle(),
                        scenario_phase=phase,
                    )
                    recorder.append(
                        stamp, "/vehicle/signal", json.dumps(pose).encode(), message_encoding="json"
                    )
                    counts["signal"] += 3
                capture.capture(tick, stamp, counts)
                if args.profile == "nuscenes" and tick % 50 == 0:
                    record_ground_truth(driver, tick, scene, stamp, recorder)
                    counts["ground_truth"] += 1
                # Export intervals are half-open and include the last recorded frame.
                recorded_until_us = stamp + 1
                raw.prune()
                lag = max(0, time.monotonic() - started - elapsed)
                max_lag = max(max_lag, lag)
                if args.timing == "realtime" and lag > args.max_lag:
                    raise RuntimeError(
                        f"Webots cannot keep realtime: lag {lag:.2f}s > {args.max_lag}s; "
                        "use --timing simulation to preserve sensor settings at slower wall time"
                    )
            capture_wall = time.monotonic() - started
            recorder.close()
            if live is not None:
                live.end_source()
                # Continue MQTT/save processing after EOF; never close the outbox
                # while a selected clip is still uploading without reporting it.
                deadline = time.monotonic() + args.post_capture_seconds
                while time.monotonic() < deadline:
                    service()
                    time.sleep(0.01)
            end_position = ego.getPosition()
            motion = (
                max(speeds["drive"], default=0) > 1
                and speeds["brake"][-1] < 0.2
                and max(speeds["resume"], default=0) > 1
                and np.linalg.norm(np.array(end_position) - start_position) > 5
            )
            if runtime:
                deadline = time.monotonic() + args.drain_timeout
                while not agent.drained() and time.monotonic() < deadline:
                    service()
                    time.sleep(0.01)
            if live is not None and (exports is None or not exports.pending()):
                # The control service persists final status only after a status
                # command is answered. Allow active UI polls to observe receipts
                # before this finite simulator disconnects its MQTT client.
                report_deadline = time.monotonic() + 10
                while time.monotonic() < report_deadline:
                    service()
                    time.sleep(0.01)
            expected_counts = {
                name: int(round(scenario.duration * 100)) * spec["hz"] // 100 for name, spec in specs.items()
            }
            sensors_ok = capture.sensor_counts == expected_counts and all(
                v > 0 for v in capture.radar_targets.values()
            )
            uploads_pending = agent.uploads_pending()
            success = (
                not uploads_pending
                and motion
                and sensors_ok
                and (capture.finite_min or 0) > 0
                and (runtime is None or runtime.drained())
            )
            with store.lock:
                capture_ids = [
                    row[0]
                    for row in store.db.execute(
                        "SELECT id FROM raw_files WHERE root=? AND state='CLOSED' "
                        "AND json_extract(metadata,'$.scene_id')=? "
                        "AND json_extract(metadata,'$.export_request') IS NULL ORDER BY t_start_us,id",
                        (str(raw.root), scene),
                    )
                ]
            result = dict(
                complete=bool(success),
                run_id=args.run_id,
                source="webots",
                scene_id=scene,
                mode="record_only" if runtime is None else "mqtt",
                motion_verified=bool(motion),
                counts=counts,
                sensor_counts=capture.sensor_counts,
                expected_sensor_counts=expected_counts,
                sensor_specs=specs,
                radar_targets=capture.radar_targets,
                profile=args.profile,
                timing_mode=args.timing,
                capture_wall_seconds=round(capture_wall, 3),
                realtime_factor=round(elapsed / capture_wall, 3),
                sampling_quantization_ms=10,
                lidar_finite_points_min=capture.finite_min,
                simulation_seconds=round(elapsed, 3),
                max_lag_seconds=round(max_lag, 3),
                displacement_m=float(np.linalg.norm(np.array(end_position) - start_position)),
                phase_speeds={p: {"max_mps": max(v), "last_mps": v[-1]} for p, v in speeds.items()},
                pending_ack=store.pending(),
                uploads_pending=uploads_pending,
                media_enabled=live is not None,
                camera_source_sha256={name: h.hexdigest() for name, h in capture.camera_hashes.items()},
                upload_states=uploader.diagnostics() if uploader else {},
                raw_files=[str(raw.root / (file_id + ".mcap")) for file_id in capture_ids],
            )
            (args.state_dir / "result.json").write_text(json.dumps(result, indent=2))
            print(json.dumps(result, indent=2), flush=True)
            return 0 if success else 2
    finally:
        # Keep Webots alive until the controller has released all sensor buffers.
        # simulationQuit can terminate the extern controller during Python cleanup.
        # The launcher closes only its own Webots process after this process exits.
        driver.simulationSetMode(driver.SIMULATION_MODE_PAUSE)
