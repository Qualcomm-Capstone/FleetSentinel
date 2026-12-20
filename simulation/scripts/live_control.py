#!/usr/bin/env python3
"""Local live console controller using the existing mTLS operator MQTT identity."""
import argparse
import os
from pathlib import Path
import sys

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "edge")]
from aiohttp import web
from simulation.control.live import LIVE_TOPICS, LiveControl
from fleetsentinel_ingest.mqtt_runtime import Connection
from simulation.control.signaling import Signaling


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--mqtt-host", default="localhost")
    parser.add_argument("--mqtt-port", type=int, default=8883)
    parser.add_argument("--port", type=int, default=8095)
    parser.add_argument("--media-url", default="http://localhost:8889")
    parser.add_argument("--media-api-url", default="http://localhost:9997")
    for name in ("ca", "cert", "key"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--signaling-url", help="Spring signaling origin. Omit for MediaMTX-only operation.")
    parser.add_argument("--stun-url")
    parser.add_argument("--turn-url")
    parser.add_argument("--uplink-bps", type=int, default=6_000_000)
    parser.add_argument("--stream-bps", type=int, default=2_000_000)
    args = parser.parse_args()
    signaling = Signaling(args.signaling_url, os.getenv("SIGNALING_SECRET"), stun=args.stun_url,
                          turn=args.turn_url, turn_secret=os.getenv("TURN_SHARED_SECRET")) if args.signaling_url else None
    args.state.parent.mkdir(parents=True, exist_ok=True)
    connection = Connection("command-service", args.mqtt_host, args.mqtt_port, args.ca, args.cert, args.key,
                            LIVE_TOPICS)
    connection.start()
    try:
        service = LiveControl(args.state, connection, args.media_url, media_api_url=args.media_api_url,
                              signaling=signaling, uplink_bps=args.uplink_bps, stream_bps=args.stream_bps)
        web.run_app(service.app(), host="127.0.0.1", port=args.port, access_log=None)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
