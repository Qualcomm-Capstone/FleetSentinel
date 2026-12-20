"""Run one FleetSentinel vehicle agent from a TOML configuration."""

import argparse
import json
import logging
from pathlib import Path
import sqlite3

from .service import read_status, serve
from .settings import load_settings


def main(argv=None):
    parser = argparse.ArgumentParser(prog="fleetsentinel-agent", description=__doc__)
    parser.add_argument("command", choices=("run", "validate", "status"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--service", action="store_true", help="require a persistent FIFO input")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        settings = load_settings(args.config, validate_files=args.command != "status", service=args.service)
        if args.command == "validate":
            print(f"Valid configuration for {settings.config.vehicle}")
            return 0
        if args.command == "status":
            status = read_status(settings.status_path)
            if status["vehicle"] != settings.config.vehicle:
                raise ValueError("status belongs to a different vehicle")
            print(json.dumps(status, sort_keys=True))
            return 0 if status["state"] == "running" else 1
        return serve(settings)
    except (ValueError, TypeError, OSError, RuntimeError, ImportError, sqlite3.Error) as exc:
        logging.error("%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
