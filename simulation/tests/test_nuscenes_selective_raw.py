"""nuScenes defaults retain raw locally; only explicit selections authorize upload."""
import json
from types import SimpleNamespace

import pytest
from mcap.reader import make_reader

from simulation.scripts import replay_nuscenes
from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from edge.tests.test_mqtt_collection import sample
from simulation.tests.test_nuscenes_stream import Dataset


def arguments(root):
    source = root / 'source'
    source.mkdir()
    return SimpleNamespace(offline=True, dataroot=source, state_dir=root / 'state',
                           vehicle='v1', version='test', policy=None, raw_max_bytes=2 * 1024 ** 2,
                           raw_retention_seconds=7200, raw_min_segment_ms=1000, drain_timeout=1)


def test_cli_default_keeps_every_raw_frame_local_without_upload_intent(tmp_path, monkeypatch):
    args = arguments(tmp_path)
    dataset = Dataset(args.dataroot)
    class Clock:
        ticks = 0
        def time_ns(self): return 1_000_000_000_000 + self.ticks
        def monotonic_ns(self): return self.ticks
        def monotonic(self): return self.ticks / 1e9
        def sleep(self, seconds): self.ticks += 1_000_000_000
    monkeypatch.setattr(replay_nuscenes, 'time', Clock())
    assert replay_nuscenes.run(args, dataset, dataset.scene) == 0
    with TelemetryStore(args.state_dir / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, args.state_dir / 'raw')
        assert not raw.pending_files()
        assert store.db.execute('SELECT count(*) FROM raw_selections').fetchone()[0] == 0
        frames = []
        for fid, metadata in store.db.execute('SELECT id,metadata FROM raw_files'):
            assert not json.loads(metadata)['upload_all']
            with raw._path(fid).open('rb') as stream:
                frames.extend(msg.data for _, _, msg in make_reader(stream).iter_messages(topics=["/lidar/LIDAR_TOP"]))
        assert frames == [b'frame-0', b'frame-1', b'frame-2']


def test_signal_focus_does_not_select_raw_but_clip_request_does(tmp_path):
    with TelemetryStore(tmp_path / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', clock_us=lambda: 1_000_000)
        recorder = RawRecorder(raw)
        for timestamp in (1_000_000, 21_000_000):
            recorder.append(timestamp, '/lidar/LIDAR_TOP', b'frame')
            recorder.close()
        c = Collector(store, Policy(channels=('*',)), clock=lambda: 22000, raw_store=raw)
        assert c.command(dict(command_id='focus', vehicle_id='v1', type='collection_policy',
                              version=1, expires_at_ms=30000,
                              policy={'focus_ms': 0, 'focus_until_ms': 29000}))['status'] == 'applied'
        assert not raw.pending_files()
        assert c.command(dict(command_id='clip', vehicle_id='v1', type='clip_request',
                              expires_at_ms=30000, start_us=1_000_000, end_us=2_000_000))['status'] == 'applied'
        assert [f['t_start_us'] for f in raw.pending_files()] == [1_000_000]
        # Expiration removes only the unselected file, preserving the accepted request.
        raw.prune(now_us=3_602_000_000)
        assert raw.diagnostics()['file_states'] == {'CLOSED': 1, 'DELETED': 1}


def test_anomaly_selects_history_and_future_but_not_unrelated_raw(tmp_path):
    with TelemetryStore(tmp_path / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw')
        recorder = RawRecorder(raw)
        recorder.append(12_000_000, '/lidar/LIDAR_TOP', b'before')
        recorder.close()
        assert not raw.pending_files()
        c = Collector(store, raw_store=raw)
        c.observe(sample(21000), now_ms=21000, anomaly=True)
        for timestamp in (22_000_000, 50_000_000):
            recorder.append(timestamp, '/lidar/LIDAR_TOP', b'after')
            recorder.close()
        assert [f['t_start_us'] for f in raw.pending_files()] == [12_000_000, 22_000_000]


def test_legacy_continuous_upload_state_cannot_silently_resume(tmp_path):
    args = arguments(tmp_path)
    dataset = Dataset(args.dataroot)
    args.state_dir.mkdir()
    with TelemetryStore(args.state_dir / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, args.state_dir / 'raw')
        recorder = RawRecorder(raw, upload_all=True)
        recorder.append(1_000_000, '/lidar/LIDAR_TOP', b'legacy')
        recorder.close()
    with pytest.raises(ValueError, match='legacy continuous'):
        replay_nuscenes.run(args, dataset, dataset.scene)
