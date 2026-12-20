"""Kill the recording process after a durable save request, then resume packaging."""
import json
import selectors
import subprocess
import sys

from fleetsentinel_ingest.clips.exports import RawExports
from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from edge.tests.test_raw_exports import messages


def test_sigkill_preserves_requested_open_prefix_past_retention(tmp_path):
    child = r'''
import json, sys, time
from pathlib import Path
from fleetsentinel_ingest.clips.exports import RawExports
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.telemetry_store import TelemetryStore
root = Path(sys.argv[1])
store = TelemetryStore(root / "edge.sqlite", "v1")
raw = RawStore(store, root / "raw", retention_us=10, clock_us=lambda: 1000)
recorder = RawRecorder(raw)
recorder.append(100, "/camera/CAM_FRONT", b"requested-frame")
exports = RawExports(raw)
exports.request(dict(command_id="save-1", mode="video", camera="CAM_FRONT", start_us=100, end_us=201))
recorder.append(300, "/camera/CAM_FRONT", b"later-frame")
print(json.dumps({"state": exports.status("save-1")["state"], "pinned": raw.diagnostics()["pinned_files"]}), flush=True)
time.sleep(60)
'''
    process = subprocess.Popen([sys.executable, "-u", "-c", child, str(tmp_path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(process.stdout, selectors.EVENT_READ)
            assert ready.select(timeout=15), "child did not persist the request"
        assert json.loads(process.stdout.readline()) == {"state": "QUEUED", "pinned": 1}
        process.kill()
        process.wait(timeout=5)
        assert process.returncode == -9
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=5)
    # Reopen after SIGKILL; expiry is already past, with no recorder close/checkpoint.
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", retention_us=10, clock_us=lambda: 100_000)
        exports = RawExports(raw)
        raw.prune()
        assert raw.diagnostics()["pinned_files"] == 1
        assert exports.status("save-1")["state"] == "QUEUED"
        assert exports.step()
        assert exports.status("save-1")["state"] == "READY"
        assert messages(raw.pending_files()) == [(100, "/camera/CAM_FRONT", b"requested-frame")]
        assert not exports.step()
