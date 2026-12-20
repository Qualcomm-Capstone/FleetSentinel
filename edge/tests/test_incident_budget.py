import pytest

from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.clips.exports import RawExports
from fleetsentinel_ingest.telemetry_store import TelemetryStore


def record(raw, timestamp, payload=b'x' * 12_000):
    recorder = RawRecorder(raw, rotation_bytes=16_000)
    recorder.append(timestamp, '/camera/CAM_FRONT', payload)
    recorder.close()
    return raw.db.execute('SELECT id FROM raw_files WHERE t_start_us=? AND root=?', (timestamp, str(raw.root))).fetchone()[0]


def complete(raw, fid):
    raw.bind_upload(fid, 'job-' + fid)
    raw.complete_file(fid, dict(id='job-' + fid, state='COMPLETED', blob_uri='s3://test/' + fid))


def test_full_incident_pool_rejects_new_request_keeps_old_and_recording_continues(tmp_path):
    with TelemetryStore(tmp_path / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes=40_000, clock_us=lambda: 10_000)
        protected = []
        for stamp in (100, 200, 300):
            protected.append(record(raw, stamp))
            assert raw.request_clip('old-' + str(stamp), stamp, stamp + 1)['state'] == 'ACCEPTED'
        rejected_file = record(raw, 400)
        rejected = raw.request_clip('rejected', 400, 401)
        assert rejected['state'] == 'REJECTED' and rejected['reason_code'] == 'INCIDENT_CAPACITY'
        assert rejected['retained_now'] and not rejected['file_ids']
        alert = raw.diagnostics()['recent_incident_rejections'][0]
        assert alert['request_id'] == 'rejected' and alert['requested'] == [400, 401]
        assert alert['stage'] == 'admission' and alert['reason_code'] == 'INCIDENT_CAPACITY'
        for stamp in range(500, 4000, 100):
            record(raw, stamp)
            assert raw.used_bytes() <= raw.max_bytes
            assert raw.incident_usage()['allocated_bytes'] <= raw.incident_max_bytes
        assert all(raw._path(fid).exists() for fid in protected)
        assert not raw._path(rejected_file).exists()
        assert not raw.request_status('rejected')['retained_now']
        complete(raw, protected[0])
        assert raw.request_clip('rejected', 400, 401)['state'] == 'REJECTED', 'free space must not auto-retry old rejection'
        assert raw.request_clip('manual-too-late', 400, 401)['reason_code'] == 'NO_RETAINED_RAW'


def test_manual_new_request_succeeds_after_receipt_only_if_original_remains(tmp_path):
    with TelemetryStore(tmp_path / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes=25_000, clock_us=lambda: 1000)
        first, second, third = [record(raw, s) for s in (100, 200, 300)]
        raw.request_clip('a', 100, 101)
        raw.request_clip('b', 200, 201)
        assert raw.request_clip('c', 300, 301)['state'] == 'REJECTED'
        complete(raw, first)
        assert raw.request_clip('c', 300, 301)['state'] == 'REJECTED'
        assert raw.request_clip('manual-c', 300, 301)['file_ids'] == [third]
        assert raw._path(second).exists()


def test_open_file_reservation_bounds_future_incident_growth_without_stopping_recording(tmp_path):
    with TelemetryStore(tmp_path / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes=40_000, clock_us=lambda: 1000)
        recorder = RawRecorder(raw, rotation_bytes=16_000)
        recorder.append(100, '/camera/CAM_FRONT', b'x' * 12_000)
        raw.request_clip('future', 100, 501)
        assert raw.incident_usage()['protected_bytes'] == 16_000
        for stamp in (200, 300, 400, 500, 600):
            recorder.append(stamp, '/camera/CAM_FRONT', b'x' * 12_000)
            assert raw.incident_usage()['allocated_bytes'] <= 40_000
        recorder.close()
        status = raw.request_status('future')
        assert status['state'] == 'PARTIAL_CAPACITY' and status['reason_code'] == 'INCIDENT_CAPACITY'
        assert status['file_ids'] and all(raw._path(fid).exists() for fid in status['file_ids'])
        assert recorder.durable_messages == 6
        assert raw.diagnostics()['recent_incident_rejections'][0]['state'] == 'PARTIAL_CAPACITY'


def test_export_reserves_workspace_and_rejected_request_never_pins_or_auto_retries(tmp_path):
    with TelemetryStore(tmp_path / 'edge.sqlite', 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=200_000, incident_max_bytes=100_000, clock_us=lambda: 1000)
        record(raw, 100)
        exports = RawExports(raw)
        command = dict(command_id='save-1', mode='video', camera='CAM_FRONT', start_us=100, end_us=101)
        assert exports.request(command)['state'] == 'QUEUED'
        assert raw.incident_usage()['reserved_output_bytes'] > 0
        # Keep admitting explicit requests until reservations fill the pool.
        accepted = ['save-1']
        for n in range(2, 10):
            rid = 'save-' + str(n)
            state = exports.request(command | {'command_id': rid})
            if state['state'] == 'REJECTED':
                rejected_id = rid
                break
            accepted.append(rid)
        else:
            raise AssertionError('output reservations did not bound admission')
        assert state['reason_code'] == 'INCIDENT_CAPACITY' and state['retained_now']
        assert not store.db.execute('SELECT 1 FROM raw_export_inputs WHERE request_id=?', (rejected_id,)).fetchone()
        for _ in accepted:
            assert exports.step()
        assert all(exports.status(r)['state'] == 'READY' for r in accepted)
        assert exports.status(rejected_id)['state'] == 'REJECTED'
        assert not exports.step()
        for f in raw.pending_files():
            complete(raw, f['id'])
        assert not exports.pending(), 'terminal rejections must not block accepted uploads from draining'
        assert exports.request(command | {'command_id': 'manual-new'})['state'] == 'QUEUED'
        assert raw.incident_usage()['allocated_bytes'] <= 100_000


def test_incident_limit_survives_restart_and_cannot_be_lowered_below_existing_protection(tmp_path):
    path = tmp_path / 'edge.sqlite'
    with TelemetryStore(path, 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes=40_000, clock_us=lambda: 1000)
        fid = record(raw, 100)
        raw.request_clip('a', 100, 101)
    with TelemetryStore(path, 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=100_000, clock_us=lambda: 1000)
        assert raw.incident_max_bytes == 40_000
        with pytest.raises(ValueError, match='below protected'):
            RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes=1000)
        assert raw._path(fid).exists()


def test_auto_limit_defaults_to_half_and_reuses_explicit_policy_after_restart(tmp_path):
    path = tmp_path / 'edge.sqlite'
    with TelemetryStore(path, 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes='auto')
        assert raw.incident_max_bytes == 50_000
        assert raw.incident_usage()['ordinary_reserved_bytes'] == 50_000
        RawStore(store, tmp_path / 'raw', max_bytes=100_000, incident_max_bytes=30_000)
    with TelemetryStore(path, 'v1') as store:
        raw = RawStore(store, tmp_path / 'raw', max_bytes=120_000, incident_max_bytes='auto')
        assert raw.incident_max_bytes == 30_000
        assert raw.incident_usage()['ordinary_reserved_bytes'] == 90_000
