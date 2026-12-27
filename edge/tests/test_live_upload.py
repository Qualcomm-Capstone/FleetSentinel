"""One Spring API, an actual edge recorder, and disposable Docker services."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import io
import json
import os
import secrets
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

import pytest
from confluent_kafka import Consumer, TopicPartition
from mcap.reader import make_reader

from fleetsentinel_ingest.agent.application import EdgeAgent
from fleetsentinel_ingest.agent.config import AgentConfig, LiveSettings, MqttSettings, RawSettings
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.proto.ingest_pb2 import SegmentRef
from simulation.services.clips import clip_services
from simulation.services.live import live_api
from simulation.services.messaging import broker, free_port, kafka, until

pytestmark = pytest.mark.skipif(os.getenv("RUN_LIVE_UPLOAD") != "1", reason="explicit Docker upload gate")


def api(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(url, data=data, headers={"Content-Type": "application/json"}, method=method)
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def test_viewer_request_becomes_a_verified_camera_clip(tmp_path):
    with ExitStack() as resources:
        mqtt = resources.enter_context(broker(tmp_path))
        bootstrap = resources.enter_context(kafka())
        clips = resources.enter_context(clip_services(
            broker=mqtt, bootstrap=bootstrap, tmp_path=tmp_path, run_id=secrets.token_hex(6),
        ))
        # No SDP offer is sent. The viewer only selects a camera and requests a save.
        media = f"http://127.0.0.1:{free_port()}"
        url = resources.enter_context(live_api(
            tmp_path, mqtt, free_port(), media, f"http://127.0.0.1:{free_port()}", clips=clips,
        ))
        config = AgentConfig(
            vehicle="vehicle-1", database=tmp_path / "edge.sqlite",
            mqtt=MqttSettings.for_vehicle("localhost", mqtt[0], mqtt[1], "vehicle-1"),
            raw=RawSettings(tmp_path / "raw", object_ca=clips.pki / "ca/ca.crt"),
            live=LiveSettings(media, signaling_url=url),
        )
        with EdgeAgent.open(config) as edge:
            until(lambda: edge.connection.online)
            stamp = time.time_ns() // 1000 - 1_000_000
            recorder = RawRecorder(edge.raw, scene_id="sample")
            recorder.append(stamp, "/camera/CAM_FRONT", b"front")
            recorder.append(stamp, "/camera/CAM_BACK", b"back")
            recorder.close()

            # A previously used agent must accept the first command after the controller migration.
            with edge.store.atomic():
                edge.store.set_meta("live_desired", json.dumps({"version": 4096, "channels": [], "expires_at_ms": 1}))
            views = url + "/api/live/views"
            viewer = api("POST", views, {"vehicle": config.vehicle, "camera": "CAM_FRONT"})
            session = views + "/" + viewer["id"]

            def drive_until(condition, timeout=15):
                def step():
                    edge.tick()
                    return condition()
                until(step, timeout=timeout)

            drive_until(lambda: json.loads(edge.store.get_meta("live_desired"))["version"] > 4096)
            desired = json.loads(edge.store.get_meta("live_desired"))
            assert desired["channels"][0]["stream"] == viewer["stream"]
            request = dict(request_id="save-1", mode="video", start_us=stamp, end_us=stamp + 1)
            assert api("POST", session + "/exports", request)["state"] == "REQUESTED"
            drive_until(lambda: edge.exports.status("save-1"))
            assert edge.exports.status("save-1")["state"] == "QUEUED"
            assert api("DELETE", session)["ended"] == "STOPPED"

            def completed():
                status = edge.exports.status("save-1")
                assert status["state"] not in {"FAILED", "REJECTED"}, status["error"]
                return status["state"] == "COMPLETED"

            drive_until(completed, timeout=60)
            status_url = session + "/exports/save-1"
            # The HTTP lookup waits for an MQTT status command to make a round trip.
            with ThreadPoolExecutor(max_workers=1) as pool:
                result = pool.submit(api, "GET", status_url)
                drive_until(result.done)
                receipt = result.result()
            assert receipt["state"] == "COMPLETED"

        # Once the edge disconnects the same viewer can still recover the receipt.
        assert api("GET", status_url) == receipt
        (obj,) = receipt["objects"]
        uri = urlsplit(obj["blob_uri"])
        assert uri.netloc == "fleet-raw"
        with clips.s3.get_object(Bucket=uri.netloc, Key=uri.path.lstrip("/"))["Body"] as body:
            payload = body.read()
        assert hashlib.sha256(payload).hexdigest() == obj["sha256"]
        reader = make_reader(io.BytesIO(payload))
        assert [(channel.topic, message.data) for _, channel, message in reader.iter_messages()] == [
            ("/camera/CAM_FRONT", b"front")
        ]

        consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "verify-clip", "enable.auto.commit": False})
        resources.callback(consumer.close)
        consumer.assign([TopicPartition("telemetry.records", 0, 0)])
        message = consumer.poll(10)
        assert message is not None and not message.error()
        assert message.key() == b"vehicle-1"
        assert dict(message.headers())["kind"] == b"RECORD_KIND_SEGMENT_REF"
        ref = SegmentRef.FromString(message.value())
        assert ref.segment_id == obj["id"]
        assert ref.blob_uri == obj["blob_uri"]
        assert ref.checksum == obj["sha256"]
        assert ref.size_bytes == len(payload)
