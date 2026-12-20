"""모든 출력 파일이 닫힌 뒤에만 업로드를 허용하고 원본 보호를 해제한다."""

from __future__ import annotations

import heapq
import json
import threading

from mcap.records import Channel, Message, Schema
from mcap.stream_reader import StreamReader

from fleetsentinel_ingest.agent.worker import BackgroundWorker
from fleetsentinel_ingest.clips.signals import (
    CONTEXT_SCHEMAS,
    SAMPLE_INTERVAL_US,
    SIGNAL_TOPIC,
    selected_signal,
)
from fleetsentinel_ingest.live.contract import CAMERAS
from fleetsentinel_ingest.mqtt_contract import identity
from fleetsentinel_ingest.telemetry_codec import encode_signal, protobuf_bytes, protobuf_row

from .coverage import merge_coverage, video_ranges
from .export_store import ExportStore
from .recorder import RawRecorder


def validate_export(command):
    identity(command["command_id"])
    start, end = command["start_us"], command["end_us"]
    if (
        type(start) is not int
        or type(end) is not int
        or not 0 <= start < end < 2**63
        or end - start > 60_000_000
    ):
        raise ValueError("export window must be positive and at most 60 seconds")
    if command.get("mode") not in ("video", "analysis"):
        raise ValueError("export mode must be video or analysis")
    if command["mode"] == "video" and command.get("camera") not in CAMERAS:
        raise ValueError("video export needs a known camera")


def _output_budget(files, records, camera, context):
    total = sum(size for _, size in records) + len(json.dumps(context))
    for file in files:
        size = file.size
        if camera is not None:
            by_channel = json.loads(file.metadata).get("channel_message_bytes", {})
            size = by_channel.get("/camera/" + camera, size)
        total += size + len(file.metadata)

    return 2 * total + 8192 * (len(files) + 1)


def _ranges(snapshots, camera, start, end):
    if camera is not None:
        return video_ranges(snapshots, camera, start, end)
    return [[max(start, item["start_us"]), min(end, item["end_us"])] for item in snapshots]


class ExportRecorder(RawRecorder):
    def __init__(self, raw, snapshots, request, mode, camera, start, end, context):
        calibration = {}
        for snapshot in snapshots:
            calibration.update(snapshot.get("calibration", {}))
        if camera is not None:
            calibration = {camera: calibration[camera]} if camera in calibration else {}

        self.request = request
        self.info = dict(
            export_request=request,
            export_mode=mode,
            requested_range=[start, end],
            context=json.loads(context),
            available_raw_ranges=_ranges(snapshots, camera, start, end),
        )
        scene = snapshots[0].get("scene_id") if snapshots else None
        super().__init__(raw, scene_id=scene, calibration=calibration)

    def _metadata(self):
        if self._file_id is None and self.store.incident_max_bytes is not None:
            self.rotation_bytes = min(self.rotation_bytes, self.store.export_remaining(self.request))
        return super()._metadata() | self.info


class RawExports(BackgroundWorker):
    """요청 구간의 영상만 추출하거나 분석용 신호를 함께 담아 새 MCAP 파일을 만든다."""

    def __init__(self, raw_store, *, source_context=None, capture_end_us=None):
        self.raw = raw_store
        # 재생 중에는 녹화 시각이 차량 시계보다 앞설 수 있다.
        self.capture_end_us = capture_end_us if capture_end_us is not None else raw_store.clock_us
        self.store = raw_store.telemetry
        self.exports = ExportStore(raw_store)
        super().__init__("raw-export", timeout=30)
        self.worker_lock = threading.Lock()
        self.source_context = {"perception_source": "unidentified"} | dict(source_context or {})
        self.exports.upgrade_snapshots()

    def _context_records(self, start, end, files):
        embedded = [
            (file.start, file.end, set(json.loads(file.metadata).get("sensor_channels", ())))
            for file in files
        ]
        last = {}
        records = []
        for record_id, kind, payload, stamp in self.exports.context_candidates(start, end):
            if kind == "signal":
                row = selected_signal(protobuf_row(kind, payload))
                if row is None:
                    continue

                channel = row["channel"]
                # 해당 구간의 MCAP에 같은 신호 채널이 있으면 DB에서 중복으로 가져오지 않는다.
                if any(
                    lo <= stamp < hi and (SIGNAL_TOPIC in topics or "/signals/" + channel in topics)
                    for lo, hi, topics in embedded
                ):
                    continue

                if channel == "zoesensors":
                    if stamp - last.get(channel, -SAMPLE_INTERVAL_US) < SAMPLE_INTERVAL_US:
                        continue
                    last[channel] = stamp

            records.append((record_id, len(payload)))

        return records

    def request(self, command, *, context=None):
        validate_export(command)
        start, end = command["start_us"], command["end_us"]
        if end > self.capture_end_us():
            raise ValueError("export requires an already captured interval")

        request = command["command_id"]
        mode = command["mode"]
        camera = command["camera"] if mode == "video" else None
        with self.store.atomic():
            # 같은 요청이 재전송돼도 최초 수락 시점의 원본 범위와 공간 예약을 그대로 사용한다.
            if self.exports.create(request, mode, camera, start, end):
                self._reserve_inputs(request, start, end, camera, context or {})

        return self.status(request)

    def _reserve_inputs(self, request, start, end, camera, context):
        files = self.exports.recordings(start, end)
        records = self._context_records(start, end, files) if camera is None else []
        wire = json.dumps(self.source_context | context, sort_keys=True)
        metadata_bytes = len(wire.encode()) * 4 + sum(len(f.metadata.encode()) * 4 + 8192 for f in files)

        error = self.exports.context_capacity_error(records, metadata_bytes)
        if error:
            self.exports.reject(request, error)
            return

        output_bytes = None
        if self.raw.incident_max_bytes is not None:
            if not self.raw.retained(start, end, camera):
                self.exports.reject(request, "NO_RETAINED_RAW")
                return

            output_bytes = _output_budget(files, records, camera, context)
            if not self.raw.can_protect({f.file_id for f in files}, output_bytes):
                self.exports.reject(request, "INCIDENT_CAPACITY")
                return

        self.exports.pin(request, wire, files, records, output_bytes)

    def retry(self, request):
        identity(request)
        self.exports.retry(request)
        return self.status(request)

    def status(self, request):
        with self.store.lock:
            row = self.exports.details(request)
            if not row:
                return None

            files = self.exports.outputs(request)
            mode, camera, start, end, state, error = row
            complete = state == "READY" and files and all(receipt for _, receipt, _ in files)
            ranges = [
                interval
                for _, _, meta in files
                for interval in json.loads(meta).get("available_raw_ranges", [])
            ]
            if not ranges:
                ranges = _ranges(self.exports.snapshots(request), camera, start, end)

            coverage, missing = merge_coverage(ranges, start, end)
            return dict(
                request_id=request,
                mode=mode,
                camera=camera,
                requested=[start, end],
                state="COMPLETED" if complete else state,
                error=error,
                reason_code=error if state == "REJECTED" else None,
                retained_now=self.raw.retained(start, end, camera) if state == "REJECTED" else None,
                coverage=coverage,
                missing=missing,
                partial=bool(missing),
                file_ids=[fid for fid, _, _ in files],
                uploaded_file_ids=[fid for fid, receipt, _ in files if receipt],
                objects=[dict(file_id=fid, **json.loads(receipt)) for fid, receipt, _ in files if receipt],
                manifests=[json.loads(meta) for _, _, meta in files],
            )

    def _input_messages(self, request, start, end, camera):
        for fid, limit, _ in self.exports.inputs(request):
            with self.raw.open_snapshot(fid) as source:
                channels, schemas = {}, {}
                records = iter(StreamReader(source, record_size_limit=256 * 1024**2).records)
                while source.tell() < limit:
                    try:
                        record = next(records)
                    except StopIteration:
                        break
                    if source.tell() > limit:
                        raise ValueError("export snapshot ends inside a record")
                    if isinstance(record, Channel):
                        channels[record.id] = record
                    elif isinstance(record, Schema):
                        schemas[record.id] = record
                    elif isinstance(record, Message):
                        channel = channels[record.channel_id]
                        timestamp = record.log_time // 1000
                        if start <= timestamp < end and (
                            camera is None or channel.topic == "/camera/" + camera
                        ):
                            schema = schemas.get(channel.schema_id)
                            yield (
                                timestamp,
                                channel.topic,
                                record.data,
                                channel.message_encoding,
                                (schema.name, schema.encoding, schema.data) if schema else None,
                                channel.metadata,
                            )

    def _context_messages(self, request, start, end):
        selected = []
        for kind, payload in self.exports.context(request):
            if kind not in CONTEXT_SCHEMAS:
                continue
            row = protobuf_row(kind, payload)
            if kind == "signal":
                row = selected_signal(row)
                if row is None:
                    continue
                payload = encode_signal(row)
            stamp = row["sensor_time"]
            if start <= stamp < end:
                selected.append(
                    (
                        stamp,
                        "/context/" + kind,
                        protobuf_bytes(payload),
                        "protobuf",
                        CONTEXT_SCHEMAS[kind],
                        {},
                    )
                )
        yield from sorted(selected, key=lambda message: message[0])

    def _live_active(self) -> bool:
        live = json.loads(self.store.get_meta("live_desired") or "{}")
        return bool(
            live.get("channels")
            and live.get("expires_at_ms", 0) * 1000 > self.raw.clock_us()
            and self.store.get_meta("live_source_ended") != "1"
        )

    def step(self) -> bool:
        with self.worker_lock:
            # 라이브 중에는 원본 보호를 유지한 채 디스크 부하가 큰 복사 작업을 미룬다.
            if self._live_active():
                return False

            job = self.exports.next_job()
            if job is None:
                return False

            self._package(*job)
            return True

    def _package(self, request, mode, camera, start, end, context):
        self.exports.start(request)
        recorder = None
        try:
            self.exports.discard_partial_outputs(request)
            snapshots = self.exports.snapshots(request)
            recorder = ExportRecorder(self.raw, snapshots, request, mode, camera, start, end, context)
            self._write_messages(recorder, request, start, end, camera)

            recorder.close()
            if not recorder.durable_messages:
                raise ValueError("no retained messages in requested interval")
            self.exports.finish(request)
        except Exception as exc:
            error = str(exc)
            if recorder is not None:
                try:
                    recorder.abandon()
                except OSError as cleanup_error:
                    error += "; partial file close failed: " + str(cleanup_error)
            self.exports.fail(request, error)

    def _write_messages(self, recorder, request, start, end, camera):
        sources = [self._input_messages(request, start, end, camera)]
        if camera is None:
            sources.append(self._context_messages(request, start, end))

        # 원본과 추가 신호를 시간순으로 합치면서 기록해 영상 전체를 메모리에 올리지 않는다.
        for stamp, topic, payload, encoding, schema, metadata in heapq.merge(*sources, key=lambda m: m[0]):
            recorder.append(
                stamp,
                topic,
                payload,
                message_encoding=encoding,
                schema=schema,
                channel_metadata=metadata,
            )

    def pending(self):
        return self.exports.has_pending()

    def _work(self):
        while not self.stop_event.is_set():
            self.step()
            self.stop_event.wait(0.1)
