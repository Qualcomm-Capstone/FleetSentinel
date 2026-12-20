#!/usr/bin/env python3
"""Launch a dedicated native Webots world and collect real simulated sensors."""
import argparse
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import uuid

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "edge")]
from fleetsentinel_ingest.mqtt_contract import identity
from simulation.webots.webots_source import Scenario
from simulation.webots.webots_rig import make_world


def positive(value):
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError("must be finite and positive")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--webots-home", type=Path, default=Path("/Applications/Webots.app"))
    parser.add_argument("--state-dir", type=Path, default=Path("../data/webots-edge"))
    parser.add_argument("--camera-recording", choices=("bgra-lz4", "legacy"), default="bgra-lz4")
    parser.add_argument("--profile", choices=("nuscenes", "basic"), default="nuscenes")
    parser.add_argument("--timing", choices=("realtime", "simulation"), default="simulation",
                        help="simulation permits slower wall time without reducing sensor fidelity")
    parser.add_argument("--run-timeout", type=positive, default=600, help="wall-clock limit including world startup")
    parser.add_argument("--raw-max-bytes", type=int, default=2 * 1024 ** 3)
    parser.add_argument("--raw-incident-max-bytes", type=int, help="incident budget; defaults to half the raw budget on first startup")
    parser.add_argument("--vehicle", default="vehicle-1")
    parser.add_argument("--host", default="localhost", help="MQTT broker")
    parser.add_argument("--port", type=int, default=8883, help="MQTT port")
    parser.add_argument("--pki", type=Path)
    parser.add_argument("--signaling-url", help="trusted Spring WebRTC signaling origin")
    parser.add_argument("--media-url", help="enable hardware WebRTC; raw clip uploads additionally require --object-ca (MQTT required)")
    parser.add_argument("--object-ca", type=Path, help="CA for the HTTPS object store")
    parser.add_argument("--post-capture-seconds", type=positive, default=30,
                        help="with media enabled, keep serving save requests after capture ends")
    parser.add_argument("--record-only", action="store_true", help="local MCAP only, no MQTT delivery claimed")
    parser.add_argument("--drive-seconds", type=positive, default=8)
    parser.add_argument("--brake-seconds", type=positive, default=5)
    parser.add_argument("--resume-seconds", type=positive, default=8)
    parser.add_argument("--speed-kmh", type=positive, default=20)
    parser.add_argument("--max-lag", type=positive, default=5)
    parser.add_argument("--drain-timeout", type=positive, default=30)
    parser.add_argument("--minimize", action="store_true", help="minimize simulator UI while observing the live console")
    parser.add_argument("--keep-open", action="store_true", help="leave the completed world paused for inspection")
    parser.add_argument("--controller", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--run-id", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        identity(args.vehicle)
        scenario = Scenario(args.drive_seconds, args.brake_seconds, args.resume_seconds, args.speed_kmh)
        if not 1 <= args.port <= 65535:
            raise ValueError("invalid MQTT port")
        if args.raw_max_bytes <= 0:
            raise ValueError("raw-max-bytes must be positive")
        args.state_dir = args.state_dir.resolve()
        args.webots_home = args.webots_home.resolve()
        if args.pki:
            args.pki = args.pki.resolve()
        if args.media_url:
            if args.record_only:
                raise ValueError("--media-url requires MQTT")
            if args.object_ca:
                args.object_ca = args.object_ca.resolve()
                if not args.object_ca.is_file():
                    raise ValueError("object CA file does not exist")
        if not args.record_only:
            if not args.pki:
                raise ValueError("provide --pki for MQTT, or --record-only for local capture")
            for name in ("ca.crt", f"{args.vehicle}.crt", f"{args.vehicle}.key"):
                if not (args.pki / name).is_file():
                    raise ValueError(f"missing MQTT credential: {args.pki / name}")
        contents = args.webots_home / "Contents"
        if not (contents / "MacOS/webots").is_file():
            raise ValueError("Webots R2025a macOS app not found; set --webots-home")
        args.state_dir.mkdir(parents=True, exist_ok=True)
        if args.controller:
            if not args.run_id:
                raise ValueError("controller must be started by the launcher")
            sys.path.insert(0, str(contents / "lib/controller/python"))
            from simulation.webots.webots_runtime import run_controller
            return run_controller(args)
        return launch(args, scenario, contents, list(sys.argv[1:] if argv is None else argv))
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        parser.exit(2, f"webots_ingest: {exc}\n")


def launch(args, scenario, contents, forwarded):
    # Reserve a state directory before either subprocess can write it.
    lock_path = args.state_dir / "launcher.lock"
    with lock_path.open("x"):
        try:
            version = subprocess.check_output([str(contents / "MacOS/webots"), "--version"], text=True, timeout=15)
            if "R2025a" not in version:
                raise ValueError("this adapter requires Webots R2025a")
            run_id = uuid.uuid4().hex
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                controller_port = listener.getsockname()[1]
            base = Path(__file__).resolve().parents[1] / "webots/worlds/fleet_sensors.wbt"
            world_dir = args.state_dir / "worlds"
            world_dir.mkdir(exist_ok=True)
            world = world_dir / "fleet_sensors.wbt"
            world.write_text(make_world(base.read_text(), args.profile))
            with (args.state_dir / "webots.log").open("w") as log:
                mode = "realtime" if args.timing == "realtime" else "fast"
                process = subprocess.Popen([str(contents / "MacOS/webots"), "--batch", f"--mode={mode}",
                                            "--stdout", "--stderr", *(["--minimize"] if args.minimize else []), f"--port={controller_port}", str(world)],
                                           stdout=log, stderr=subprocess.STDOUT)
                keep = False
                try:
                    # Preserve the user's normal process environment; never read .env files.
                    child_env = os.environ.copy()
                    child_env["WEBOTS_HOME"] = str(args.webots_home)
                    # The Webots launcher mistakes python3.12's suffix for a controller
                    # file type. Use the same venv interpreter's extensionless alias.
                    interpreter = Path(sys.executable).with_name("python")
                    if not interpreter.is_file() or not interpreter.samefile(sys.executable):
                        raise RuntimeError("run with a virtual environment containing bin/python")
                    command = [str(contents / "MacOS/webots-controller"), f"--port={controller_port}",
                               "--robot-name=fleet-vehicle", str(interpreter), str(Path(__file__).resolve()),
                               *forwarded, "--state-dir", str(args.state_dir),
                               "--webots-home", str(args.webots_home),
                               *(["--pki", str(args.pki)] if args.pki else []),
                               "--controller", "--run-id", run_id]
                    controller_log = args.state_dir / "controller.log"
                    with controller_log.open("w") as output, subprocess.Popen(command, env=child_env, stdout=output,
                                                                             stderr=subprocess.STDOUT) as controller:
                        try:
                            code = controller.wait(timeout=args.run_timeout)
                        except BaseException:
                            controller.terminate()
                            try:
                                controller.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                controller.kill()
                                controller.wait()
                            raise
                    print(controller_log.read_text(), end="", flush=True)
                    result_path = args.state_dir / "result.json"
                    result = json.loads(result_path.read_text()) if result_path.exists() else {}
                    if code or result.get("run_id") != run_id or not result.get("complete"):
                        raise RuntimeError(f"Webots controller did not complete this run (exit={code}, "
                                           f"matching_run={result.get('run_id') == run_id}); "
                                           "see controller.log and webots.log")
                    keep = args.keep_open
                    return 0
                finally:
                    if not keep:
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.terminate()
                            try:
                                process.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                process.kill()
                                process.wait()
        finally:
            lock_path.unlink()


if __name__ == "__main__":
    raise SystemExit(main())
