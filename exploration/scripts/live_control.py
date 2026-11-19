#!/usr/bin/env python3
"""Local live console controller using the existing mTLS operator MQTT identity."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from aiohttp import web
from fleetsentinel_ingest.live_control import LIVE_TOPICS, LiveControl
from fleetsentinel_ingest.mqtt_runtime import Connection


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
    args = parser.parse_args()
    args.state.parent.mkdir(parents=True, exist_ok=True)
    connection = Connection("command-service", args.mqtt_host, args.mqtt_port, args.ca, args.cert, args.key,
                            LIVE_TOPICS)
    connection.start()
    try:
        service = LiveControl(args.state, connection, args.media_url, media_api_url=args.media_api_url)
        web.run_app(service.app(), host="127.0.0.1", port=args.port, access_log=None)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
