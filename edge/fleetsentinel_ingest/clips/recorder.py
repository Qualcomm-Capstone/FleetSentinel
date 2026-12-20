"""MCAP을 디스크에 동기화한 뒤에만 DB의 녹화 구간을 갱신한다."""

from __future__ import annotations

import hashlib
import io
import json
import os
import struct
from pathlib import Path

from mcap.data_stream import RecordBuilder
from mcap.exceptions import McapError
from mcap.reader import make_reader
from mcap.records import Channel, DataEnd, Footer, Message, Metadata, Schema
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, IndexType, Writer

from fleetsentinel_ingest.clips.coverage import add_camera_sample
from fleetsentinel_ingest.clips.store import sync_directory
from fleetsentinel_ingest.telemetry_store import CapacityError

MAGIC = b"\x89MCAP0\r\n"
TAIL_BYTES = 50  # DataEnd 13바이트, Footer 29바이트, 종료 매직 8바이트


class RecordTooLarge(CapacityError):
    """빈 녹화 파일에도 단일 메시지가 들어가지 않는다."""


class _HashedFile(io.BufferedWriter):
    def __init__(self, path):
        super().__init__(io.FileIO(path, "xb"))
        self.digest = hashlib.sha256()

    def write(self, data):
        size = super().write(data)
        self.digest.update(memoryview(data)[:size])
        return size


def _encoded(record):
    builder = RecordBuilder()
    record.write(builder)
    return builder.end()


def _writer(stream, metadata):
    writer = Writer(
        stream,
        use_chunking=False,
        compression=CompressionType.NONE,
        index_types=IndexType.NONE,
        repeat_schemas=False,
        repeat_channels=False,
        use_statistics=False,
        use_summary_offsets=False,
    )
    writer.start(profile="fleetsentinel", library="fleetsentinel-ingest")
    writer.add_metadata(
        "fleetsentinel.raw",
        {
            "scene_id": metadata.get("scene_id") or "",
            "calibration": json.dumps(metadata.get("calibration", {}), sort_keys=True),
        },
    )
    if metadata.get("export_request"):
        writer.add_metadata(
            "fleetsentinel.export",
            {
                "manifest": json.dumps(
                    {
                        key: metadata[key]
                        for key in (
                            "export_request",
                            "export_mode",
                            "requested_range",
                            "context",
                            "available_raw_ranges",
                        )
                    },
                    sort_keys=True,
                )
            },
        )
    return writer


class RawRecorder:
    def __init__(
        self,
        store,
        *,
        clock_us=None,
        rotation_us=10_000_000,
        rotation_bytes=256 * 1024**2,
        scene_id=None,
        calibration=None,
        upload_all=False,
    ):
        if rotation_us <= 0 or rotation_bytes <= TAIL_BYTES:
            raise ValueError("invalid raw rotation bounds")
        self.store = store
        self.clock_us = clock_us or store.clock_us
        self.rotation_us, self.rotation_bytes = rotation_us, min(rotation_bytes, store.recording_file_limit)
        self.scene_id, self.calibration = scene_id, dict(calibration or {})
        self.upload_all = upload_all
        self._fp = self._writer = self._file_id = None
        self._channels = {}
        self._channel_bytes = {}
        self._camera_ranges = {}
        self._last = None
        self._count = 0
        self.durable_messages = 0

    def _metadata(self):
        return {
            "scene_id": self.scene_id,
            "calibration": self.calibration,
            "upload_all": self.upload_all,
            "sensor_channels": sorted(self._channels),
            "sample_count": self._count,
            "channel_message_bytes": dict(self._channel_bytes),
            "camera_ranges": self._camera_ranges,
            "reservation_bytes": self.rotation_bytes,
        }

    def _channel_size(self, topic, encoding, schema, metadata):
        if topic in self._channels:
            if self._channels[topic][1:] != (encoding, schema, metadata):
                raise ValueError("channel schema or encoding changed within a segment")
            return 0
        size = len(_encoded(Channel(1, topic, encoding, metadata, 1 if schema else 0)))
        if schema:
            name, schema_encoding, data = schema
            size += len(_encoded(Schema(1, data, schema_encoding, name)))
        return size

    def append(
        self,
        timestamp_us,
        topic,
        data,
        *,
        message_encoding="application/octet-stream",
        schema=None,
        channel_metadata=None,
    ):
        with self.store.write_lock:
            return self._append(
                timestamp_us,
                topic,
                data,
                message_encoding=message_encoding,
                schema=schema,
                channel_metadata=channel_metadata,
            )

    def _append(
        self,
        timestamp_us,
        topic,
        data,
        *,
        message_encoding="application/octet-stream",
        schema=None,
        channel_metadata=None,
    ):
        if type(timestamp_us) is not int or timestamp_us < 0:
            raise ValueError("timestamp must be nonnegative integer microseconds")
        if self._last is not None and timestamp_us < self._last:
            raise ValueError("raw input must be ordered by timestamp")
        if not isinstance(data, bytes) or not isinstance(topic, str) or not topic:
            raise ValueError("raw payload must be bytes with a nonempty topic")
        channel_metadata = dict(channel_metadata or {})
        # MCAP 메시지 한 건에는 본문 외에 레코드 헤더 9바이트와 고정 필드 22바이트가 들어간다.
        message_bytes = 31 + len(data)
        if self._fp and timestamp_us - self._start >= self.rotation_us:
            self.close()
        channel_bytes = self._channel_size(topic, message_encoding, schema, channel_metadata)
        if self._fp and self._fp.tell() + channel_bytes + message_bytes + TAIL_BYTES > self.rotation_bytes:
            self.close()
            channel_bytes = self._channel_size(topic, message_encoding, schema, channel_metadata)
        if self._fp is None:
            self._count, self._channels, self._channel_bytes, self._camera_ranges = 0, {}, {}, {}
            # 메타데이터에 따라 헤더 길이가 달라진다. 실제 파일을 만들기 전에 첫 메시지까지 들어갈지 확인한다.
            probe = io.BytesIO()
            _writer(probe, self._metadata())
            header_bytes = probe.tell()
            needed = header_bytes + channel_bytes + message_bytes + TAIL_BYTES
            if needed > self.rotation_bytes:
                raise RecordTooLarge("single raw message exceeds segment rotation byte limit")
            self.store.ensure_space(needed, now_us=self.clock_us())
            self._file_id, path = self.store.begin_file(timestamp_us, self._metadata())
            self._fp = _HashedFile(path)
            sync_directory(self.store.root)
            self._writer = _writer(self._fp, self._metadata())
            self._start = timestamp_us
        else:
            self.store.ensure_space(channel_bytes + message_bytes, now_us=self.clock_us())
        if topic not in self._channels:
            sid = (
                self._writer.register_schema(name=schema[0], encoding=schema[1], data=schema[2])
                if schema
                else 0
            )
            cid = self._writer.register_channel(
                topic=topic, message_encoding=message_encoding, schema_id=sid, metadata=channel_metadata
            )
            self._channels[topic] = (cid, message_encoding, schema, channel_metadata)
        self._writer.add_message(
            channel_id=self._channels[topic][0],
            log_time=timestamp_us * 1000,
            publish_time=timestamp_us * 1000,
            data=data,
        )
        self._fp.flush()
        os.fsync(self._fp.fileno())
        self._last, self._count = timestamp_us, self._count + 1
        self._channel_bytes[topic] = self._channel_bytes.get(topic, 0) + message_bytes
        if topic.startswith("/camera/"):
            add_camera_sample(self._camera_ranges.setdefault(topic, []), timestamp_us)
        self.durable_messages += 1
        self.refresh_coverage()

    def refresh_coverage(self):
        if self._fp is None:
            return

        # 아직 쓰지 않은 종료 레코드의 공간도 미리 잡아 두어 파일을 닫을 때 용량 한도를 넘지 않게 한다.
        self.store.update_open(self._file_id, self._last + 1, self._fp.tell() + TAIL_BYTES, self._metadata())

    def tick(self, timestamp_us):
        if self._fp and timestamp_us - self._start >= self.rotation_us:
            self.close()

    def close(self):
        if self._fp is None:
            return
        self._writer.finish()
        self._fp.flush()
        os.fsync(self._fp.fileno())
        self._fp.close()
        self.store.seal_file(
            self._file_id, self._start, self._last + 1, self._metadata(), sha256=self._fp.digest.hexdigest()
        )
        self._fp = self._writer = self._file_id = None
        self._channels, self._count, self._channel_bytes, self._camera_ranges = {}, 0, {}, {}

    def abandon(self):
        """미완성 파일은 업로드 대상으로 등록하지 않고 닫는다."""

        with self.store.write_lock:
            stream = self._fp
            self._fp = self._writer = self._file_id = None
            self._channels, self._count, self._channel_bytes, self._camera_ranges = {}, 0, {}, {}
            if stream is not None:
                stream.close()


def recover_file(store, file_id, metadata):
    """마지막으로 온전히 읽은 레코드까지만 남기고 MCAP 종료 정보를 다시 쓴다. 메시지가 없으면 유실로 표시한다."""
    partial, final = store._path(file_id, ".partial"), store._path(file_id)
    path = partial if partial.exists() else final
    channels, channel_bytes, count, first, last, valid_end = {}, {}, 0, None, None, 0
    camera_ranges = {}
    if path.exists():
        with path.open("rb") as stream:
            try:
                for record in StreamReader(stream, record_size_limit=256 * 1024**2).records:
                    if isinstance(record, (DataEnd, Footer)):
                        break
                    if isinstance(record, Channel):
                        channels[record.id] = record.topic
                    elif isinstance(record, Message):
                        topic = channels[record.channel_id]
                        channel_bytes[topic] = channel_bytes.get(topic, 0) + 31 + len(record.data)
                        timestamp = record.log_time // 1000
                        if topic.startswith("/camera/"):
                            add_camera_sample(camera_ranges.setdefault(topic, []), timestamp)
                        first = timestamp if first is None else min(first, timestamp)
                        last = timestamp if last is None else max(last, timestamp)
                        count += 1
                    valid_end = stream.tell()
            except (McapError, EOFError, struct.error):
                pass
    if count == 0:
        store.mark_lost(file_id, path.stat().st_size if path.exists() else 0)
        return
    with path.open("r+b") as stream:
        stream.truncate(valid_end)
        stream.seek(valid_end)
        stream.write(_encoded(DataEnd(0)))
        stream.write(_encoded(Footer(0, 0, 0)))
        stream.write(MAGIC)
        stream.flush()
        os.fsync(stream.fileno())
    metadata.update(
        sensor_channels=sorted(set(channels.values())),
        sample_count=count,
        channel_message_bytes=channel_bytes,
        camera_ranges=camera_ranges,
    )
    store.seal_file(file_id, first, last + 1, metadata)


def replay_mcap(path, recorder, *, clock=None, on_message=None, shift_us=0):
    if Path(path).resolve().is_relative_to(recorder.store.root):
        raise ValueError("replay source must be outside the managed destination spool")
    with open(path, "rb") as stream:
        channels = {}
        for record in StreamReader(stream).records:
            if isinstance(record, Channel):
                channels[record.id] = record.topic
            elif isinstance(record, Metadata) and record.name == "fleetsentinel.raw":
                recorder.calibration.update(json.loads(record.metadata.get("calibration", "{}")))
                recorder.scene_id = record.metadata.get("scene_id") or recorder.scene_id
            elif isinstance(record, Message):
                topic = channels.get(record.channel_id)
                if topic == "/tf/calibration":
                    value = json.loads(record.data)
                    recorder.calibration[value["channel"]] = json.dumps(value, sort_keys=True)
                elif topic == "/vehicle/signal" and recorder.scene_id is None:
                    recorder.scene_id = json.loads(record.data).get("scene_id")
    try:
        with open(path, "rb") as stream:
            reader = make_reader(stream)
            summary = reader.get_summary()
            # 인덱스가 없는 MCAP을 정렬하면 전체 파일이 메모리에 올라간다.
            indexed = bool(summary and summary.chunk_indexes)
            for schema, channel, message in reader.iter_messages(log_time_order=indexed):
                if shift_us is None:
                    shift_us = recorder.clock_us() - message.log_time // 1000
                timestamp = message.log_time // 1000 + shift_us
                if clock:
                    clock(timestamp)
                recorder.append(
                    timestamp,
                    channel.topic,
                    message.data,
                    message_encoding=channel.message_encoding,
                    schema=(schema.name, schema.encoding, schema.data) if schema else None,
                    channel_metadata=channel.metadata,
                )
                if on_message:
                    on_message(schema, channel, message)
    finally:
        recorder.close()
