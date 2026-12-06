#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
boot=$(PYTHONPATH=exploration exploration/.venv/bin/python scripts/gke/probe.py)
echo "120 MQTT records, zero pending. Checking ClickHouse for $boot"
fleet exec -i deploy/flink-validation -c validation -- python - "$boot" <<'PY'
import os, sys, time, urllib.request as http, uuid
boot = uuid.UUID(sys.argv[1])
sql = f"SELECT seq FROM fleet.signals WHERE vehicle_id='vehicle-0001' AND boot_id='{boot}' ORDER BY seq FORMAT TabSeparated"
req = http.Request(os.environ["CLICKHOUSE_HTTP_URL"], sql.encode(), {
    "X-ClickHouse-User": os.environ["CH_USER"], "X-ClickHouse-Key": os.environ["CH_PASSWORD"]})
for _ in range(30):
    with http.urlopen(req,timeout=5) as response:
        rows = [int(x) for x in response.read().splitlines()]
    if rows == list(range(120)):
        print("ClickHouse keys match all 120 ACKed records")
        break
    time.sleep(1)
else:
    raise SystemExit(f"Key mismatch, found {len(rows)} records")
PY
