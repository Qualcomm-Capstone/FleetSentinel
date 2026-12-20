"""Read-only timing probes around the actual clip transport and server catalog."""
import threading
import time

from fleetsentinel_ingest.clip_mqtt import MqttClipTransport
from tests.test_webots_pipeline_live import ch_rows


def now_us():
    return time.time_ns() // 1000


class TimedClipTransport(MqttClipTransport):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.operations = []
        self.current_job = None

    def control(self, method, path, body=None):
        started = now_us()
        result = super().control(method, path, body)
        if method == 'POST' and not path:
            self.current_job = result['id']
        elif path:
            self.current_job = path.strip('/').split('/')[0]
        # Never record presigned URLs, tokens, certificates or arbitrary bodies.
        self.operations.append(dict(operation=method + ' ' + ('create' if not path else path.rsplit('/', 1)[-1]
                                    if path.count('/') > 1 else 'status'),
                                    job_id=self.current_job, started_us=started, finished_us=now_us(),
                                    state=result.get('state')))
        return result

    def put(self, url, data):
        started = now_us()
        etag = super().put(url, data)
        self.operations.append(dict(operation='PUT part', job_id=self.current_job,
                                    started_us=started, finished_us=now_us(), bytes=len(data)))
        return etag


class CatalogProbe:
    """Observe reference visibility and read object bytes without delaying replay."""
    def __init__(self, ch_port, vehicle, s3, poll_seconds=.1):
        self.ch_port, self.vehicle, self.s3 = ch_port, vehicle, s3
        self.poll_seconds = poll_seconds
        self.active, self.stop = threading.Event(), threading.Event()
        self.lock = threading.Lock()
        self.seen = {}
        self.errors = []
        self.thread = threading.Thread(target=self._run, name='clip-visibility-probe')
        self.thread.start()

    def snapshot(self):
        with self.lock:
            return {key: dict(value) for key, value in self.seen.items()}

    def _run(self):
        try:
            while not self.stop.wait(self.poll_seconds):
                if not self.active.is_set():
                    continue
                rows = ch_rows("SELECT segment_id,blob_uri,size_bytes FROM fleet.segments "
                               f"WHERE vehicle_id='{self.vehicle}'", self.ch_port)
                observed = now_us()
                for row in rows:
                    if row['segment_id'] in self.seen:
                        continue
                    bucket, key = row['blob_uri'].removeprefix('s3://').split('/', 1)
                    response = self.s3.get_object(Bucket=bucket, Key=key, Range='bytes=0-63')
                    with response['Body'] as body:
                        header = body.read()
                    assert header.startswith(b'\x89MCAP0\r\n'), 'catalog object is not a readable MCAP'
                    with self.lock:
                        self.seen[row['segment_id']] = dict(catalog_seen_us=observed,
                            object_readable_us=now_us(), size_bytes=int(row['size_bytes']))
        except BaseException as exc:
            self.errors.append(repr(exc))

    def close(self):
        self.stop.set()
        self.thread.join(35)
        if self.thread.is_alive():
            raise RuntimeError('catalog visibility probe did not stop')


def latency_summary(request_us, reply_us, jobs, operations, visibility):
    """Cumulative durations from the one operator request; no percentile inference."""
    ids = {row['id'] for row in jobs}
    assert ids and ids == visibility.keys()
    parts = [op for op in operations if op['operation'] == 'PUT part']
    assert ids == {op['job_id'] for op in parts}
    seconds = lambda value: (int(value) - request_us) / 1e6
    rows = []
    for job in jobs:
        ident = job['id']
        writes = [op for op in parts if op['job_id'] == ident]
        rows.append(dict(job_id=ident, bytes=job['actual_size_bytes'],
            job_created_s=seconds(job['created_us']),
            first_put_started_s=seconds(min(op['started_us'] for op in writes)),
            last_put_finished_s=seconds(max(op['finished_us'] for op in writes)),
            verified_s=seconds(job['verified_us']), reference_kafka_acked_s=seconds(job['published_us']),
            catalog_seen_s=seconds(visibility[ident]['catalog_seen_us']),
            object_readable_s=seconds(visibility[ident]['object_readable_us'])))
    return dict(operator_accept_reply_s=seconds(reply_us),
        first_object_readable_s=min(row['object_readable_s'] for row in rows),
        all_puts_finished_s=max(row['last_put_finished_s'] for row in rows),
        all_objects_verified_s=max(row['verified_s'] for row in rows),
        all_references_kafka_acked_s=max(row['reference_kafka_acked_s'] for row in rows),
        all_references_queryable_s=max(row['catalog_seen_s'] for row in rows),
        all_objects_readable_s=max(row['object_readable_s'] for row in rows),
        files=rows, bytes=sum(row['bytes'] for row in rows))
