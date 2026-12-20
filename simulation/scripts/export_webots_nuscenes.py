#!/usr/bin/env python3
"""Export one completed Webots run as a validated nuScenes camera/LiDAR subset."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "edge"))
from fleetsentinel_ingest.webots_export import VERSION, export_webots


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="new output directory; existing datasets are never overwritten")
    parser.add_argument("--version", default=VERSION)
    args = parser.parse_args()
    try:
        report = export_webots(args.state_dir, args.out, version=args.version)
    except (ValueError, OSError, KeyError) as exc:
        parser.exit(2, f"export_webots_nuscenes: {exc}\n")
    print(json.dumps({"output": str(args.out.resolve()), "counts": report["counts"],
                      "validation": report["validation"], "missing_values": report["missing_values"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
