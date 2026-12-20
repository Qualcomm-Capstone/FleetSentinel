"""Exact-window original-message exports with durable input pins.

Input snapshots are complete fsynced MCAP prefixes, including an open recorder.
Derived files share the managed spool's hard size budget. They are not eligible
for the uploader until all output files are sealed and the READY commit releases
input pins. A crash retries packaging; it cannot silently upload a partial export.
"""
from __future__ import annotations

import heapq
import json
import threading

from google.protobuf.message import DecodeError
from mcap.records import Channel, Message, Schema
from mcap.stream_reader import StreamReader

from .incident_signals import CONTEXT_SCHEMAS, SAMPLE_INTERVAL_US, SIGNAL_TOPIC, selected_signal
from .live_sessions import CAMERAS
from .mqtt_contract import identity
from .raw_recorder import RawRecorder, TAIL_BYTES
from .raw_coverage import video_ranges, scan_camera_ranges
from .telemetry_codec import encode_signal, protobuf_bytes, protobuf_row


def validate_export(command):
    identity(command["command_id"])
    start, end = command["start_us"], command["end_us"]
    if type(start) is not int or type(end) is not int or not 0 <= start < end or end - start > 60_000_000:
        raise ValueError("export window must be positive and at most 60 seconds")
    if command.get("mode") not in ("video", "analysis"):
        raise ValueError("export mode must be video or analysis")
    if command["mode"] == "video" and command.get("camera") not in CAMERAS:
        raise ValueError("video export needs a known camera")


class RawExports:
    def __init__(self, raw_store, *, source_context=None, capture_end_us=None):
        self.raw = raw_store
        # Only the selected interval follows the source timeline. Retention
        # and live viewer leases still run on the store's wall clock.
        self.capture_end_us = capture_end_us if capture_end_us is not None else raw_store.clock_us
        self.store, self.db = raw_store.telemetry, raw_store.db
        self.stop_event = threading.Event()
        self.thread = None
        self.worker_lock = threading.Lock()
        self.source_context = {"perception_source": "unidentified"} | dict(source_context or {})
        with self.store.atomic():
            for rid, kind, payload in self.db.execute("SELECT id,kind,payload FROM ring WHERE sensor_time_us IS NULL").fetchall():
                try:
                    stamp = protobuf_row(kind, payload)["sensor_time"]
                except (KeyError, ValueError, EOFError, IndexError, DecodeError):
                    stamp = -1  # Unidentified legacy records are not invented context.
                self.db.execute("UPDATE ring SET sensor_time_us=? WHERE id=?", (stamp, rid))
            # Old accepted requests must keep their original byte prefix, even
            # when the source file grew after their snapshot was taken.
            for rid, fid, limit, metadata in self.db.execute("SELECT request_id,file_id,limit_bytes,metadata FROM raw_export_inputs").fetchall():
                item = json.loads(metadata)
                if "camera_ranges" not in item:
                    path = self.raw._path(fid, ".partial")
                    if not path.exists():
                        path = self.raw._path(fid)
                    with path.open("rb") as source:
                        item["camera_ranges"] = scan_camera_ranges(source, limit)
                    self.db.execute("UPDATE raw_export_inputs SET metadata=? WHERE request_id=? AND file_id=?", (json.dumps(item, sort_keys=True), rid, fid))

    def _context_admission(self, start, end, analysis, metadata_bytes, files):
        rows = []
        if analysis:
            embedded = []
            for _, _, _, metadata, lo, hi, _ in files:
                topics = set(json.loads(metadata).get("sensor_channels", ()))
                embedded.append((lo, hi, topics))
            last = {}
            candidates = self.db.execute(
                "SELECT id,kind,payload,sensor_time_us FROM ring WHERE sensor_time_us>=? AND sensor_time_us<? "
                "AND kind IN ('signal','perception') ORDER BY sensor_time_us,id", (start, end))
            for rid, kind, payload, stamp in candidates:
                if kind == "signal":
                    row = selected_signal(protobuf_row(kind, payload))
                    if row is None:
                        continue
                    channel = row["channel"]
                    if any(lo <= stamp < hi and (SIGNAL_TOPIC in topics or "/signals/" + channel in topics)
                           for lo, hi, topics in embedded):
                        continue
                    if channel == "zoesensors":
                        if stamp - last.get(channel, -SAMPLE_INTERVAL_US) < SAMPLE_INTERVAL_US:
                            continue
                        last[channel] = stamp
                rows.append((rid, len(payload)))
        pinned = {rid: size for rid, size in self.db.execute("SELECT id,length(payload) FROM ring WHERE EXISTS(SELECT 1 FROM raw_export_context_refs WHERE record_id=ring.id)")}
        pinned.update(rows)
        if sum(pinned.values()) > self.store.max_export_context_bytes:
            return rows, "CONTEXT_CAPACITY"
        page = self.db.execute("PRAGMA page_size").fetchone()[0]
        used = (self.db.execute("PRAGMA page_count").fetchone()[0] - self.db.execute("PRAGMA freelist_count").fetchone()[0]) * page
        # Reserve DB headroom for ordinary acquisition and command/ACK progress.
        # Context payload is never copied; this bounds the reference/manifest work.
        headroom = max(64 * 1024, self.store.max_db_bytes // 4)
        if used + metadata_bytes + len(rows) * 256 + 32768 > self.store.max_db_bytes - headroom:
            return rows, "METADATA_CAPACITY"
        return rows, None

    def request(self, command, *, context=None):
        validate_export(command)
        if command["end_us"] > self.capture_end_us():
            raise ValueError("export requires an already captured interval")
        request = command["command_id"]
        params = (str(self.raw.root), command["mode"], command.get("camera") if command["mode"] == "video" else None,
                  command["start_us"], command["end_us"])
        with self.store.atomic():
            prior = self.db.execute("SELECT root,mode,camera,start_us,end_us FROM raw_exports WHERE id=?", (request,)).fetchone()
            if prior:
                if prior != params:
                    raise ValueError("export request id reused")
                return self.status(request)
            self.db.execute("INSERT INTO raw_exports VALUES (?,?,?,?,?,?,'QUEUED',?,NULL)",
                            (request, *params, "{}"))
            # Consecutive recording files divide a sampled stream. The normal
            # interval from one file's final sample to the next file's first
            # sample is not evidence of loss. Keep deleted/lost files in LEAD's
            # ordering so their missing intervals can never be bridged over.
            files = self.db.execute("""WITH originals AS (
                SELECT *,LAG(id) OVER (PARTITION BY json_extract(metadata,'$.scene_id') ORDER BY t_start_us,id) AS previous_file_id,LEAD(t_start_us) OVER (
                    PARTITION BY json_extract(metadata,'$.scene_id') ORDER BY t_start_us,id) AS next_start
                FROM raw_files WHERE root=? AND json_extract(metadata,'$.export_request') IS NULL
            ), coverage AS (
                SELECT *,CASE WHEN state='CLOSED' AND next_start-t_end_us<=250000 THEN MAX(t_end_us,next_start)
                    ELSE t_end_us END AS coverage_end FROM originals
            ) SELECT id,state,size_bytes,metadata,t_start_us,coverage_end,previous_file_id FROM coverage
                WHERE state IN ('OPEN','CLOSED') AND t_start_us<? AND coverage_end>?
                ORDER BY t_start_us,id""",
                                    (str(self.raw.root), command["end_us"], command["start_us"])).fetchall()
            context_wire = json.dumps(self.source_context | (context or {}), sort_keys=True)
            context_rows, context_error = self._context_admission(command["start_us"], command["end_us"],
                command["mode"] == "analysis",
                len(context_wire.encode()) * 4 + sum(len(f[3].encode()) * 4 + 8192 for f in files), files)
            if context_error:
                self.db.execute("UPDATE raw_exports SET state='REJECTED',error=? WHERE id=?", (context_error, request))
                return self.status(request)
            if self.raw.incident_max_bytes is not None:
                context_bytes = sum(size for _, size in context_rows)
                # A hard output allowance, not an assertion that future file
                # sizes are known exactly. Admission reserves room before pinning
                # inputs; packaging cannot consume ordinary recording headroom.
                input_bytes = sum((json.loads(f[3]).get("channel_message_bytes", {}).get("/camera/" + command["camera"], f[2])
                                   if command["mode"] == "video" else f[2]) + len(f[3]) for f in files)
                output_bytes = 2 * (input_bytes + context_bytes + len(json.dumps(context or {}))) + 8192 * (len(files) + 1)
                reason = None
                if not self.raw.retained(command["start_us"], command["end_us"], command.get("camera") if command["mode"] == "video" else None):
                    reason = "NO_RETAINED_RAW"
                elif not self.raw.can_protect({f[0] for f in files}, output_bytes):
                    reason = "INCIDENT_CAPACITY"
                if reason:
                    self.db.execute("UPDATE raw_exports SET state='REJECTED',error=? WHERE id=?", (reason, request))
                    return self.status(request)
                self.db.execute("INSERT INTO raw_export_reservations VALUES (?,?,?)", (request, str(self.raw.root), output_bytes))
            self.db.execute("UPDATE raw_exports SET context=? WHERE id=?", (context_wire, request))
            for fid, state, size, metadata, lo, hi, previous_file_id in files:
                limit = size - TAIL_BYTES if state == "OPEN" else size
                if limit > 0:
                    self.db.execute("INSERT INTO raw_export_inputs VALUES (?,?,?,?)", (
                        request, fid, limit, json.dumps(dict(json.loads(metadata), start_us=lo, end_us=hi, file_id=fid, previous_file_id=previous_file_id))))
            if command["mode"] == "analysis":
                # Immutable input IDs, shared by overlapping requests. Ring eviction
                # honors these references until packaging succeeds (including retry).
                self.db.executemany("INSERT INTO raw_export_context_refs VALUES (?,?)", ((request, rid) for rid, _ in context_rows))
        return self.status(request)

    def retry(self, request):
        """Retry an accepted failed export from its original protected snapshot."""
        identity(request)
        with self.store.atomic():
            if self.status(request) is None:
                raise ValueError("unknown export request")
            self.db.execute("UPDATE raw_exports SET state='QUEUED',error=NULL WHERE id=? AND root=? AND state='FAILED'",
                            (request, str(self.raw.root)))
        return self.status(request)

    def status(self, request):
        with self.store.lock:
            row = self.db.execute("SELECT mode,camera,start_us,end_us,state,error FROM raw_exports WHERE id=? AND root=?",
                                  (request, str(self.raw.root))).fetchone()
            if not row:
                return None
            # Retention may delete a local copy after server confirmation. Its
            # durable receipt remains proof of completion and the object address.
            files = self.db.execute("SELECT id,receipt,metadata FROM raw_files WHERE root=? AND (state!='DELETED' OR receipt IS NOT NULL) "
                                    "AND json_extract(metadata,'$.export_request')=?", (str(self.raw.root), request)).fetchall()
            mode, camera, start, end, state, error = row
            complete = state == "READY" and files and all(receipt for _, receipt, _ in files)
            ranges = [interval for _, _, meta in files for interval in json.loads(meta).get("available_raw_ranges", [])]
            if not ranges:
                snapshots = [json.loads(r[0]) for r in self.db.execute("SELECT metadata FROM raw_export_inputs WHERE request_id=? ORDER BY json_extract(metadata,'$.start_us'),file_id", (request,))]
                ranges = video_ranges(snapshots, camera, start, end) if mode == "video" else [
                    [max(start, item["start_us"]), min(end, item["end_us"])] for item in snapshots]
            coverage = []
            for lo, hi in sorted(ranges):
                if coverage and lo <= coverage[-1][1]:
                    coverage[-1][1] = max(coverage[-1][1], hi)
                else:
                    coverage.append([lo, hi])
            missing, cursor = [], start
            for lo, hi in coverage:
                if lo > cursor:
                    missing.append([cursor, lo])
                cursor = max(cursor, hi)
            if cursor < end:
                missing.append([cursor, end])
            return dict(request_id=request, mode=mode, camera=camera, requested=[start, end],
                        state="COMPLETED" if complete else state, error=error,
                        reason_code=error if state == "REJECTED" else None,
                        retained_now=self.raw.retained(start, end, camera) if state == "REJECTED" else None,
                        coverage=coverage, missing=missing, partial=bool(missing),
                        file_ids=[fid for fid, _, _ in files],
                        uploaded_file_ids=[fid for fid, receipt, _ in files if receipt],
                        objects=[dict(file_id=fid, **json.loads(receipt)) for fid, receipt, _ in files if receipt],
                        manifests=[json.loads(meta) for _, _, meta in files])

    def _input_messages(self, request, start, end, camera):
        with self.store.lock:
            files = self.db.execute("SELECT file_id,limit_bytes,metadata FROM raw_export_inputs WHERE request_id=? "
                                    "ORDER BY json_extract(metadata,'$.start_us'),file_id", (request,)).fetchall()
        for fid, limit, _ in files:
            # Opening a descriptor under the shared manifest lock closes the
            # partial->final rename race without locking while reading payloads.
            with self.store.lock:
                path = self.raw._path(fid, ".partial")
                try:
                    source = path.open("rb")
                except FileNotFoundError:
                    source = self.raw._path(fid).open("rb")
            with source:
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
                        if start <= timestamp < end and (camera is None or channel.topic == "/camera/" + camera):
                            schema = schemas.get(channel.schema_id)
                            yield (timestamp, channel.topic, record.data, channel.message_encoding,
                                   (schema.name, schema.encoding, schema.data) if schema else None, channel.metadata)

    def _context_messages(self, request, start, end):
        # Legacy accepted exports retain their old snapshot until completed.
        with self.store.lock:
            rows = self.db.execute("SELECT kind,payload FROM raw_export_context WHERE request_id=?", (request,)).fetchall()
            rows += self.db.execute("SELECT r.kind,r.payload FROM ring r JOIN raw_export_context_refs x ON x.record_id=r.id WHERE x.request_id=?", (request,)).fetchall()
        selected = []
        for kind, payload in rows:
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
                selected.append((stamp, "/context/" + kind, protobuf_bytes(payload),
                                 "protobuf", CONTEXT_SCHEMAS[kind], {}))
        yield from sorted(selected, key=lambda message: message[0])

    def _reset_output(self, request):
        # Only derived, not-yet-eligible files from this packaging attempt.
        with self.store.atomic():
            files = self.db.execute("SELECT id,receipt FROM raw_files WHERE root=? AND state!='DELETED' "
                                    "AND json_extract(metadata,'$.export_request')=?", (str(self.raw.root), request)).fetchall()
            if any(receipt for _, receipt in files):
                raise ValueError("cannot replace a completed export")
            for fid, _ in files:
                self.db.execute("DELETE FROM raw_selections WHERE file_id=?", (fid,))
                self.db.execute("UPDATE raw_files SET state='DELETING' WHERE id=?", (fid,))
        for fid, _ in files:
            self.raw._finish_delete(fid)

    def step(self):
        with self.worker_lock:
            live = json.loads(self.store.get_meta("live_desired") or "{}")
            if (live.get("channels") and live.get("expires_at_ms", 0) * 1000 > self.raw.clock_us()
                    and self.store.get_meta("live_source_ended") != "1"):
                return False  # Pins are durable; copying may wait behind live.
            with self.store.lock:
                row = self.db.execute("SELECT id,mode,camera,start_us,end_us,context FROM raw_exports "
                                      "WHERE root=? AND state IN ('QUEUED','PACKAGING') ORDER BY rowid LIMIT 1",
                                      (str(self.raw.root),)).fetchone()
            if row is None:
                return False
            request, mode, camera, start, end, context = row
            with self.store.atomic():
                self.db.execute("UPDATE raw_exports SET state='PACKAGING' WHERE id=?", (request,))
            recorder = None
            try:
                self._reset_output(request)
                with self.store.lock:
                    snapshots = [json.loads(r[0]) for r in self.db.execute(
                        "SELECT metadata FROM raw_export_inputs WHERE request_id=? ORDER BY json_extract(metadata,'$.start_us'),file_id", (request,))]
                calibration = {}
                for snapshot in snapshots:
                    calibration.update(snapshot.get("calibration", {}))
                if mode == "video":
                    calibration = {camera: calibration[camera]} if camera in calibration else {}
                info = dict(export_request=request, export_mode=mode, requested_range=[start, end],
                            context=json.loads(context), available_raw_ranges=(video_ranges(snapshots, camera, start, end) if mode == "video" else [
                                [max(start, s["start_us"]), min(end, s["end_us"])] for s in snapshots]))

                class ExportRecorder(RawRecorder):
                    def _metadata(self):
                        if self._file_id is None and self.store.incident_max_bytes is not None:
                            self.rotation_bytes = min(self.rotation_bytes, self.store.export_remaining(request))
                        return super()._metadata() | info

                recorder = ExportRecorder(self.raw, scene_id=snapshots[0].get("scene_id") if snapshots else None,
                                          calibration=calibration)
                sources = [self._input_messages(request, start, end, camera if mode == "video" else None)]
                if mode == "analysis":
                    sources.append(self._context_messages(request, start, end))
                for stamp, topic, payload, encoding, schema, metadata in heapq.merge(*sources, key=lambda m: m[0]):
                    recorder.append(stamp, topic, payload, message_encoding=encoding, schema=schema,
                                    channel_metadata=metadata)
                recorder.close()
                if not recorder.durable_messages:
                    raise ValueError("no retained messages in requested interval")
                with self.store.atomic():
                    self.db.execute("UPDATE raw_exports SET state='READY',error=NULL WHERE id=?", (request,))
                    self.db.execute("DELETE FROM raw_export_inputs WHERE request_id=?", (request,))
                    self.db.execute("DELETE FROM raw_export_context WHERE request_id=?", (request,))
                    self.db.execute("DELETE FROM raw_export_context_refs WHERE request_id=?", (request,))
                    self.db.execute("DELETE FROM raw_export_reservations WHERE request_id=?", (request,))
            except Exception as exc:
                error = str(exc)
                if recorder:
                    try:
                        recorder.abandon()
                    except OSError as cleanup_error:
                        error += "; partial file close failed: " + str(cleanup_error)
                with self.store.atomic():
                    self.db.execute("UPDATE raw_exports SET state='FAILED',error=? WHERE id=?", (error, request))
            return True

    def pending(self):
        with self.store.lock:
            requests = [r[0] for r in self.db.execute("SELECT id FROM raw_exports WHERE root=?", (str(self.raw.root),))]
        # A rejected request never acquired work. It must not hold shutdown's
        # upload drain open or become an implicit retry after space is freed.
        return any(self.status(r)["state"] not in ("COMPLETED", "REJECTED") for r in requests)

    def start(self):
        if self.thread:
            raise RuntimeError("export worker already started")
        def work():
            while not self.stop_event.is_set():
                self.step()
                self.stop_event.wait(.1)
        self.thread = threading.Thread(target=work, name="raw-export", daemon=True)
        self.thread.start()

    def close(self):
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=30)
            if self.thread.is_alive():
                raise RuntimeError("export worker did not stop")
