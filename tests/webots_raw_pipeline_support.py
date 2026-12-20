"""Real clip service + HTTPS object storage extension of the Webots pipeline gate."""
from collections import Counter
from contextlib import ExitStack, contextmanager
from types import SimpleNamespace
import io
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from mcap.records import Channel, Message, Metadata
from mcap.stream_reader import StreamReader
import numpy as np
from PIL import Image

from fleetsentinel_ingest.proto import ingest_pb2
from fleetsentinel_ingest.clip_mqtt import MqttClipTransport
from fleetsentinel_ingest.clip_upload import ClipUploader, PART_BYTES
from fleetsentinel_ingest.raw_store import RawStore, file_sha256
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.webots_source import LIDAR_DTYPE
from tests.test_mqtt_integration import ROOT, connect, run

MINIO_IMAGE = 'fleet-minio:RELEASE.2025-04-08T15-41-24Z'


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def inspect_capture(path, *, validate=False):
    """Read real bytes and embedded metadata, with no sensor reconstruction."""
    channels, counts, sensor_counts, targets = {}, Counter(), Counter(), Counter()
    first = last = None
    calibration = None
    scene = None
    samples = 0
    with Path(path).open('rb') as stream:
        for record in StreamReader(stream).records:
            if isinstance(record, Metadata) and record.name == 'fleetsentinel.raw':
                calibration = json.loads(record.metadata['calibration'])
                scene = record.metadata['scene_id']
            elif isinstance(record, Channel):
                channels[record.id] = record
            elif isinstance(record, Message):
                ts = record.log_time // 1000
                first = ts if first is None else min(first, ts)
                last = ts if last is None else max(last, ts)
                samples += 1
                channel = channels[record.channel_id]
                topic = channel.topic
                kind = topic.split('/')[1]
                counts[kind] += 1
                name = topic.rsplit('/', 1)[-1]
                if kind in ('camera', 'lidar', 'radar'):
                    sensor_counts[name] += 1
                if not validate:
                    continue
                if kind == 'camera':
                    if channel.message_encoding == 'application/x-fleetsentinel-bgra-lz4':
                        from fleetsentinel_ingest.raw_camera import unpack
                        frame = unpack(record.data)
                        assert (frame.width, frame.height) == (1600, 900)
                    else:
                        assert channel.message_encoding == 'image/jpeg'
                        with Image.open(io.BytesIO(record.data)) as frame:
                            assert frame.size == (1600, 900)
                            frame.verify()
                elif kind == 'lidar':
                    assert channel.message_encoding == 'application/x-webots-lidar'
                    assert channel.metadata['intensity'] == 'unavailable'
                    cloud = np.frombuffer(record.data, dtype=LIDAR_DTYPE)
                    assert len(cloud) == 32 * 1080
                    assert set(cloud['layer_id']) == set(range(32))
                    assert np.isfinite(cloud['x']).sum() > 1000
                    assert 'intensity' not in cloud.dtype.names
                elif kind == 'radar':
                    radar = json.loads(record.data)
                    assert radar['source'] == 'webots'
                    assert {'rcs', 'vx', 'vy', 'elevation'} <= set(radar['unavailable_fields'])
                    for target in radar['targets']:
                        assert set(target) == {'distance_m', 'azimuth_rad', 'radial_speed_mps', 'received_power_dbm'}
                        assert all(np.isfinite(v) for v in target.values())
                    targets[name] += len(radar['targets'])
    assert calibration and scene and first is not None
    metadata = dict(scene_id=scene, calibration=calibration,
                    sensor_channels=sorted(c.topic for c in channels.values()), sample_count=samples)
    return dict(metadata=metadata, start_us=first, end_us=last + 1,
                counts=dict(counts), sensor_counts=dict(sensor_counts), radar_targets=dict(targets))


@contextmanager
def clip_services(*, broker, bootstrap, topic, vehicle, tmp_path, evidence_dir, run_id, raw_report):
    # Import inside the function to avoid a cycle with the signal gate.
    from tests.test_webots_pipeline_live import eventually, http, cleanup_container
    work = tmp_path / 'clips'
    work.mkdir()
    containers = []
    process = None
    log = None
    pg, obj, tls, health = port(), port(), port(), port()
    pg_name, minio_name, tls_name = [f'fleet-webots-{role}-{run_id}' for role in ('pg', 'minio', 'https')]
    def start(name, *args):
        containers.append(name)
        run('docker', 'run', '-d', '--name', name, '--network', 'fleet', *args)
    try:
        start(pg_name, '--memory', '256m', '-p', f'127.0.0.1:{pg}:5432',
              '-e', 'POSTGRES_DB=fleetsentinel', '-e', 'POSTGRES_USER=fleet', '-e', 'POSTGRES_PASSWORD=fleet-local',
              'postgres:17.11-alpine', '-c', 'shared_buffers=32MB', '-c', 'max_connections=30')
        start(minio_name, '--memory', '512m', '-p', f'127.0.0.1:{obj}:9000',
              '-e', 'MINIO_ROOT_USER=admin', '-e', 'MINIO_ROOT_PASSWORD=password',
              '-v', '/data', MINIO_IMAGE, 'server', '/data', '--address', ':9000')
        s3 = boto3.client('s3', endpoint_url=f'http://127.0.0.1:{obj}', region_name='us-east-1',
                          aws_access_key_id='admin', aws_secret_access_key='password',
                          config=Config(signature_version='s3v4', retries={'max_attempts': 0},
                                        connect_timeout=2, read_timeout=10, s3={'addressing_style': 'path'}))
        def ready():
            try:
                s3.list_buckets()
                return True
            except Exception:
                return False
        eventually(ready, 60, 'real MinIO S3 service')
        s3.create_bucket(Bucket='fleet-raw')
        pki = work / 'pki'
        run('env', f'PKI_DIR={pki}', 'bash', str(ROOT / 'scripts/gen-certs.sh'), vehicle)
        nginx = work / 'https.conf'
        nginx.write_text((ROOT / 'infra/minio-tls.conf').read_text().replace(
            'http://minio:9000', f'http://{minio_name}:9000').replace('listen 9443 ssl;', 'listen 9443 ssl;\n    access_log off;'))
        tls_memory = int(os.environ.get('WEBOTS_LOAD_TLS_MEMORY_MIB', '64'))
        assert 64 <= tls_memory <= 512
        raw_report['https_proxy_memory_mib'] = tls_memory
        start(tls_name, '--memory', f'{tls_memory}m', '-p', f'127.0.0.1:{tls}:9443',
              '-v', f'{nginx}:/etc/nginx/conf.d/default.conf:ro',
              '-v', f'{pki / "server"}:/pki/server:ro', 'nginx:1.30.6-alpine')
        java = Path(run('/usr/libexec/java_home', '-v', '21')) / 'bin/java'
        jar = ROOT / 'backend/service-clip-upload/build/libs/service-clip-upload-0.1.0.jar'
        raw_report['gateway_jar_sha256'] = file_sha256(jar)
        raw_report['minio_image'] = MINIO_IMAGE
        log = (evidence_dir / 'gateway.log').open('w')
        args = [str(java), '-Xms64m', '-Xmx384m', '-jar', str(jar), '--spring.profiles.active=local',
                f'--spring.datasource.url=jdbc:postgresql://127.0.0.1:{pg}/fleetsentinel',
                '--spring.datasource.username=fleet', '--spring.datasource.password=fleet-local',
                f'--spring.kafka.bootstrap-servers={bootstrap}',
                f'--fleetsentinel.gateway.topics.records={topic}',
                f'--fleetsentinel.object-store.endpoint=http://127.0.0.1:{obj}',
                f'--fleetsentinel.object-store.presign-endpoint=https://localhost:{tls}',
                '--fleetsentinel.object-store.access-key=admin', '--fleetsentinel.object-store.secret-key=password',
                f'--fleetsentinel.clips.mqtt.uri=ssl://localhost:{broker[0]}',
                f'--fleetsentinel.clips.mqtt.pki-directory={broker[1]}',
                f'--spring.ssl.bundle.pem.gateway.keystore.certificate=file:{pki}/server/server.crt',
                f'--spring.ssl.bundle.pem.gateway.keystore.private-key=file:{pki}/server/server.key',
                f'--spring.ssl.bundle.pem.gateway.truststore.certificate=file:{pki}/ca/ca.crt',
                '--spring.grpc.server.port=0', '--server.port=0', '--server.address=127.0.0.1',
                f'--management.server.port={health}', '--management.server.address=127.0.0.1']
        poll_ms = int(os.environ.get('WEBOTS_LOAD_WORKER_POLL_MS', '500'))
        assert poll_ms >= 10
        args.append(f'--fleetsentinel.clips.worker-poll-interval-ms={poll_ms}')
        raw_report['worker_poll_interval_ms'] = poll_ms
        process = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        def gateway_ready():
            assert process.poll() is None, 'gateway exited; see gateway.log'
            try:
                return http(f'http://127.0.0.1:{health}/actuator/health/readiness')['status'] == 'UP'
            except OSError:
                return False
        eventually(gateway_ready, 90, 'production gateway readiness')
        print('RAW_GATEWAY_READY', flush=True)
        yield SimpleNamespace(s3=s3, tls=tls, pki=pki, pg_name=pg_name, work=work,
                              jar_sha256=raw_report['gateway_jar_sha256'],
                              process=process, health=health, containers=containers)
    finally:
        if process is not None:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        if log:
            log.close()
        for name in reversed(containers):
            cleanup_container(name, name, raw_report)
        if raw_report.get('storage_verified') and not raw_report['cleanup_errors']:
            shutil.rmtree(work)
        (evidence_dir / 'raw-upload.json').write_text(json.dumps(raw_report, indent=2))

    assert not raw_report['cleanup_errors'], raw_report['cleanup_errors']
    assert not any(raw_report[name + '_container_state']['OOMKilled'] for name in containers)


def validate_raw_pipeline(*, capture, broker, bootstrap, topic, vehicle, tmp_path, evidence_dir, run_id, report):
    from tests.test_webots_pipeline_live import eventually
    source = json.loads((capture / 'result.json').read_text())
    raw_report = report['raw_upload'] = dict(passed=False, files=[], cleanup_errors=[])
    with clip_services(broker=broker, bootstrap=bootstrap, topic=topic, vehicle=vehicle,
                       tmp_path=tmp_path, evidence_dir=evidence_dir, run_id=run_id, raw_report=raw_report) as services:
        s3, tls, pki, pg_name = services.s3, services.tls, services.pki, services.pg_name
        process, work, containers = services.process, services.work, services.containers
        with ExitStack() as stack:
            store = stack.enter_context(TelemetryStore(evidence_dir / 'clips.sqlite', vehicle))
            raw = RawStore(store, work / 'spool')
            files = []
            for original in source['raw_files']:
                path = Path(original).resolve()
                assert path.is_relative_to(capture.resolve())
                info = inspect_capture(path)
                file_id, destination = raw.begin_file(info['start_us'], info['metadata'])
                shutil.copyfile(path, destination)
                raw.seal_file(file_id, info['start_us'], info['end_us'], info['metadata'])
                files.append(dict(info, file_id=file_id, source=path))
            request = raw.request_clip('native-webots-' + run_id, min(f['start_us'] for f in files), max(f['end_us'] for f in files))
            assert set(request['file_ids']) == {f['file_id'] for f in files}
            raw_report['selection'] = request
            # This is a separate connection with the existing raw vehicle identity;
            # its signal replay is finished and its old connection is closed by caller.
            connection = connect(broker, vehicle, [f'fleet/v1/{vehicle}/clip/response'])
            stack.callback(connection.close)
            transport = MqttClipTransport(connection, vehicle, object_ca=pki / 'ca/ca.crt')
            uploader = ClipUploader(store, raw, transport)
            stack.callback(uploader.close)
            uploader.start()
            last_print = [0]
            def done():
                connection.drain(transport.receive)
                assert process.poll() is None
                statuses = [uploader.status_for_file(f['file_id']) for f in files]
                assert all(s['state'] not in ('FAILED', 'ABORTED') for s in statuses), statuses
                if time.monotonic() - last_print[0] >= 15:
                    print('RAW_UPLOAD=' + json.dumps(uploader.diagnostics()), flush=True)
                    last_print[0] = time.monotonic()
                return all(s['state'] == 'COMPLETED' for s in statuses)
            eventually(done, 240, 'all HTTPS uploads, server checksums and Kafka ACK receipts')
            assert not raw.pending_files()
            assert store.db.execute('SELECT count(*) FROM raw_selections WHERE pinned=1').fetchone()[0] == 0
            raw_report['unpinned_after_completed'] = len(files)
            sensor_counts, radar_targets, counts = Counter(), Counter(), Counter()
            for f in files:
                receipt = json.loads(store.db.execute('SELECT receipt FROM raw_files WHERE id=?', (f['file_id'],)).fetchone()[0])
                parsed = urlsplit(receipt['blob_uri'])
                assert parsed.scheme == 's3' and parsed.netloc == 'fleet-raw'
                downloaded = work / (f['file_id'] + '.downloaded.mcap')
                # Independently read the stored object over verified HTTPS, too.
                reader = boto3.client('s3', endpoint_url=f'https://localhost:{tls}', region_name='us-east-1',
                    aws_access_key_id='admin', aws_secret_access_key='password', verify=str(pki / 'ca/ca.crt'),
                    config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}))
                response = reader.get_object(Bucket=parsed.netloc, Key=parsed.path.lstrip('/'))
                with response['Body'] as body, downloaded.open('wb') as out:
                    shutil.copyfileobj(body, out)
                digest = file_sha256(downloaded)
                assert digest == receipt['sha256'] == file_sha256(f['source'])
                assert downloaded.stat().st_size == receipt['size_bytes'] == f['source'].stat().st_size
                decoded = inspect_capture(downloaded, validate=True)
                assert decoded['metadata'] == f['metadata']
                assert (decoded['start_us'], decoded['end_us']) == (f['start_us'], f['end_us'])
                counts.update(decoded['counts'])
                sensor_counts.update(decoded['sensor_counts'])
                radar_targets.update(decoded['radar_targets'])
                parts = json.loads(store.db.execute('SELECT parts FROM clip_uploads WHERE file_id=?', (f['file_id'],)).fetchone()[0])
                assert len(parts) == (receipt['size_bytes'] + PART_BYTES - 1) // PART_BYTES
                raw_report['files'].append(dict(source=f['source'].name, file_id=f['file_id'], receipt=receipt,
                    sha256=digest, size_bytes=downloaded.stat().st_size, part_count=len(parts),
                    start_us=f['start_us'], end_us=f['end_us'], metadata=f['metadata']))
                downloaded.unlink()
            assert dict(sensor_counts) == source['sensor_counts']
            assert dict(radar_targets) == source['radar_targets']
            raw_report.update(sensor_counts=dict(sensor_counts), radar_targets=dict(radar_targets),
                              mcap_topics_by_kind=dict(counts), bytes=sum(f['size_bytes'] for f in raw_report['files']))
            # Independently prove the server persisted checksum verification and the Kafka ACK.
            sql = "SELECT json_agg(row_to_json(v)) FROM (SELECT j.id,j.state,j.actual_sha256,j.actual_size_bytes,o.published_at IS NOT NULL AS kafka_acked FROM clip_upload_jobs j JOIN clip_upload_outbox o ON o.job_id=j.id ORDER BY j.id) v"
            rows = json.loads(run('docker', 'exec', pg_name, 'psql', '-U', 'fleet', '-d', 'fleetsentinel', '-Atc', sql))
            assert len(rows) == len(files)
            receipts = {f['receipt']['id']: f for f in raw_report['files']}
            for row in rows:
                assert row['state'] == 'COMPLETED' and row['kafka_acked']
                assert row['actual_sha256'] == receipts[row['id']]['sha256']
                assert row['actual_size_bytes'] == receipts[row['id']]['size_bytes']
            raw_report['server_receipts'] = rows
            assert len(s3.list_objects_v2(Bucket='fleet-raw').get('Contents', [])) == len(files)
            assert not s3.list_multipart_uploads(Bucket='fleet-raw').get('Uploads')
            raw_report['storage_verified'] = True
    assert not raw_report['cleanup_errors'], raw_report['cleanup_errors']
    assert not any(raw_report[name + '_container_state']['OOMKilled'] for name in containers)
    return raw_report


def validate_references(raw_report, messages, ch_port, vehicle, evidence_dir):
    from tests.test_webots_pipeline_live import ch_rows, eventually
    wanted = {f['receipt']['id']: f for f in raw_report['files']}
    references = {}
    for message in messages:
        headers = {k: v.decode() for k, v in message.headers()}
        if headers.get('kind') != 'RECORD_KIND_SEGMENT_REF':
            continue
        if message.key().decode() != vehicle:
            continue
        assert headers['vehicle_id'] == vehicle
        assert headers['producer_origin'] == 'clip-upload'
        assert headers["payload_format"] == "protobuf-v1"
        reference = ingest_pb2.SegmentRef.FromString(message.value())
        record = dict(segment_id=reference.segment_id,
                      scene_id=reference.scene_id if reference.HasField("scene_id") else None,
                      checksum=reference.checksum, size_bytes=reference.size_bytes, blob_uri=reference.blob_uri,
                      sample_count=reference.sample_count, sensor_channels=list(reference.sensor_channels),
                      state=ingest_pb2.SegmentRef.State.Name(reference.state),
                      drop_reason=reference.drop_reason if reference.HasField("drop_reason") else None,
                      calibration=dict(reference.calibration))
        f = wanted[record['segment_id']]
        assert headers['boot_id'] == 'clip-' + record['segment_id'] and headers['seq'] == '0'
        assert record['checksum'] == f['sha256'] and record['size_bytes'] == f['size_bytes']
        assert record['blob_uri'] == f['receipt']['blob_uri']
        assert record['scene_id'] == f['metadata']['scene_id']
        assert record['sample_count'] == f['metadata']['sample_count']
        assert record['sensor_channels'] == f['metadata']['sensor_channels']
        assert {k: json.loads(v) for k, v in record['calibration'].items()} == f['metadata']['calibration']
        assert record['state'] == 'UPLOADED' and record['drop_reason'] is None
        references[record['segment_id']] = record
    assert set(references) == set(wanted)
    rows = []
    def stored():
        nonlocal rows
        rows = ch_rows('SELECT *,toUnixTimestamp64Micro(t_start) AS start_us,toUnixTimestamp64Micro(t_end) AS end_us '
                       f"FROM fleet.segments WHERE vehicle_id='{vehicle}'", ch_port)
        return len(rows) == len(wanted)
    eventually(stored, 90, 'all verified segment references in Flink/ClickHouse catalog')
    for row in rows:
        f = wanted[row['segment_id']]
        for field in ('checksum', 'blob_uri', 'scene_id', 'sensor_channels', 'sample_count', 'state', 'drop_reason', 'calibration'):
            assert row[field] == references[row['segment_id']][field], field
        assert int(row['size_bytes']) == f['size_bytes']
        assert int(row['start_us']) == f['start_us'] and int(row['end_us']) == f['end_us']
    raw_report.update(passed=True, kafka_unique_references=len(references), clickhouse_segments=len(rows))
    (evidence_dir / 'segments.json').write_text(json.dumps(rows, indent=2))
    (evidence_dir / 'raw-upload.json').write_text(json.dumps(raw_report, indent=2))
