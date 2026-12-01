"""Independent HTTPS object, PostgreSQL receipt and Kafka reference audit."""
import hashlib
import json
from urllib.parse import urlsplit

import boto3
from botocore.config import Config

from fleetsentinel_ingest.proto import ingest_pb2
from fleetsentinel_ingest.telemetry_codec import protobuf_bytes
from fleetsentinel_ingest.raw_store import file_sha256
from tests.test_mqtt_integration import ROOT, run
from tests.test_webots_pipeline_live import topic_snapshot


def audit_archive(services, raw, store, exports, bootstrap, report):
    archive = report["archive"]
    reader = boto3.client("s3", endpoint_url=f"https://localhost:{services.tls}", region_name="us-east-1",
        aws_access_key_id="admin", aws_secret_access_key="password", verify=str(services.pki / "ca/ca.crt"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
    wanted = {}
    for exported in exports:
        assert exported["state"] == "COMPLETED"
        for receipt in exported["objects"]:
            fid = receipt["file_id"]
            location = urlsplit(receipt["blob_uri"])
            response = reader.get_object(Bucket=location.netloc, Key=location.path.lstrip("/"))
            digest, size = hashlib.sha256(), 0
            with response["Body"] as body:
                for block in iter(lambda: body.read(1024 * 1024), b""):
                    digest.update(block)
                    size += len(block)
            assert digest.hexdigest() == receipt["sha256"] == file_sha256(raw._path(fid))
            assert size == receipt["size_bytes"] == raw._path(fid).stat().st_size
            metadata = json.loads(store.db.execute("SELECT metadata FROM raw_files WHERE id=?", (fid,)).fetchone()[0])
            wanted[receipt["id"]] = dict(receipt=receipt, metadata=metadata)
            archive["files"].append(dict(file_id=fid, bytes=size, sha256=digest.hexdigest(), blob_uri=receipt["blob_uri"]))
    assert not raw.pending_files()
    assert raw.diagnostics()["pinned_files"] == 0
    assert len(services.s3.list_objects_v2(Bucket="fleet-raw").get("Contents", [])) == len(wanted)
    assert not services.s3.list_multipart_uploads(Bucket="fleet-raw").get("Uploads")
    sql = "SELECT json_agg(row_to_json(v)) FROM (SELECT j.id,j.state,j.actual_sha256,j.actual_size_bytes,o.published_at IS NOT NULL AS kafka_acked FROM clip_upload_jobs j JOIN clip_upload_outbox o ON o.job_id=j.id ORDER BY j.id) v"
    rows = json.loads(run("docker", "exec", services.pg_name, "psql", "-U", "fleet", "-d", "fleetsentinel", "-Atc", sql))
    assert {r["id"] for r in rows} == set(wanted)
    for row in rows:
        receipt = wanted[row["id"]]["receipt"]
        assert row["state"] == "COMPLETED" and row["kafka_acked"]
        assert row["actual_sha256"] == receipt["sha256"]
        assert row["actual_size_bytes"] == receipt["size_bytes"]
    messages, _ = topic_snapshot(bootstrap, "telemetry.records")
    references, structured = {}, {}
    for message in messages:
        headers = dict(message.headers())
        assert message.key() == b"vehicle-1"
        kind = headers["kind"]
        if kind != b"RECORD_KIND_SEGMENT_REF":
            key = (headers["boot_id"], headers["stream_id"], headers["seq"])
            if key in structured:
                assert structured[key] == (kind, message.value())
            structured[key] = (kind, message.value())
            continue
        assert headers["payload_format"] == b"protobuf-v1"
        reference = ingest_pb2.SegmentRef.FromString(message.value())
        record = dict(segment_id=reference.segment_id, checksum=reference.checksum,
                      size_bytes=reference.size_bytes, blob_uri=reference.blob_uri,
                      sample_count=reference.sample_count, sensor_channels=list(reference.sensor_channels),
                      state=ingest_pb2.SegmentRef.State.Name(reference.state))
        expected = wanted[record["segment_id"]]
        receipt, metadata = expected["receipt"], expected["metadata"]
        assert record["checksum"] == receipt["sha256"] and record["size_bytes"] == receipt["size_bytes"]
        assert record["blob_uri"] == receipt["blob_uri"]
        assert record["sample_count"] == metadata["sample_count"]
        assert record["sensor_channels"] == metadata["sensor_channels"]
        assert record["state"] == "UPLOADED"
        references[record["segment_id"]] = record
    assert set(references) == set(wanted)
    # Exact payload multiset, independent of batch retries or stream sequencing.
    from collections import Counter
    with store.lock:
        retained = store.db.execute("SELECT kind,payload FROM ring").fetchall()
    kind_names = {"signal": b"RECORD_KIND_SIGNAL", "perception": b"RECORD_KIND_PERCEPTION"}
    assert Counter(structured.values()) == Counter((kind_names[kind], protobuf_bytes(payload)) for kind, payload in retained)
    archive.update(storage_verified=True, kafka_unique_references=len(references),
                   structured_records_verified=len(structured), server_receipts=rows)
