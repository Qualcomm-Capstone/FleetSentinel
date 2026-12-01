"""Actual nuScenes -> mTLS command -> WHIP relay -> two Chromium viewers.

RUN_LIVE_MEDIA=1 PYTHONPATH=exploration .venv/bin/python -m pytest ...
Owned containers/processes only. No .env files or pre-existing fleet jobs are used.
"""
import asyncio
from contextlib import ExitStack
import json
import hashlib
from collections import Counter
import os
from pathlib import Path
import queue
import socket
import signal
import subprocess
import threading
import time
import uuid

from aiohttp import ClientSession, web
from mcap.reader import make_reader
import pytest

from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.incident_signals import SIGNAL_TOPIC
from fleetsentinel_ingest.live_control import LIVE_TOPICS, LiveControl
from fleetsentinel_ingest.live_media import LiveEdge
from fleetsentinel_ingest.mqtt_runtime import EdgeRuntime
from fleetsentinel_ingest.nuscenes_player import iter_scene_events, scene_calibration
from fleetsentinel_ingest.nuscenes_runtime import SceneReplay
from fleetsentinel_ingest.raw_recorder import RawRecorder
from fleetsentinel_ingest.raw_exports import RawExports
from fleetsentinel_ingest.raw_store import RawStore
from fleetsentinel_ingest.telemetry_codec import protobuf_bytes, protobuf_row
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from tests.test_mqtt_integration import broker, kafka, connect, run, ROOT

pytestmark = pytest.mark.skipif(os.environ.get("RUN_LIVE_MEDIA") != "1", reason="explicit browser/Docker live gate")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def wait_for(check, seconds=10):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        result = await check()
        if result:
            return result
        await asyncio.sleep(.05)
    raise AssertionError("live condition timed out")


async def owned_browser_pid(browser):
    session = await browser.new_browser_cdp_session()
    try:
        processes = await session.send("SystemInfo.getProcessInfo")
        return next(int(p["id"]) for p in processes["processInfo"] if p["type"] == "browser")
    finally:
        await session.detach()


async def close_owned_browser(browser, pid, label, report):
    # Branded Chrome on macOS can finish the page and WebRTC session yet hang
    # waiting for process shutdown. Only the PID returned by this freshly
    # launched browser's own CDP session may be terminated; never search/kill
    # the user's Chrome by process name.
    try:
        await asyncio.wait_for(browser.close(), timeout=5)
    except asyncio.TimeoutError:
        report.setdefault("browser_shutdown_fallback", []).append(label)
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        async def gone():
            try:
                os.kill(pid, 0)
                return False
            except ProcessLookupError:
                return True
        try:
            await wait_for(gone, seconds=5)
        except AssertionError:
            os.kill(pid, signal.SIGKILL)
            await wait_for(gone, seconds=5)


def test_actual_nuscenes_two_independent_browser_viewers(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path))


def test_real_can_matches_displayed_frames(broker, kafka, tmp_path):
    asyncio.run(scenario(broker, tmp_path, signal_bootstrap=kafka))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_ARCHIVE") != "1", reason="explicit real storage gate")
def test_live_save_reaches_object_store_and_server_reference(broker, kafka, tmp_path):
    asyncio.run(scenario(broker, tmp_path, archive_bootstrap=kafka))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_OUTAGE") != "1", reason="explicit media outage gate")
def test_live_returns_to_current_picture_after_media_outage(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, media_outage=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_SOAK") != "1", reason="explicit five-minute synthetic duration gate")
def test_two_viewers_continue_for_five_minutes(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, soak_seconds=300))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_BANDWIDTH") != "1", reason="explicit isolated uplink policing gate")
def test_one_camera_adapts_to_limited_vehicle_uplink(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, uplink_kbit=350))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_BANDWIDTH") != "1", reason="explicit shared uplink policing gate")
def test_two_cameras_share_limited_vehicle_uplink(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, uplink_kbit=700, shared_uplink=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_TIMEOUT") != "1", reason="explicit thirty-second offline start gate")
def test_offline_start_expires_before_late_vehicle_reconnect(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, pending_start=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_REVOKE") != "1", reason="explicit server-side media revocation gate")
def test_server_revokes_one_reader_without_stopping_shared_publisher(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, server_revoke=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_RETRY") != "1", reason="explicit failed export retry gate")
def test_failed_export_retries_protected_snapshot_from_browser(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, export_failure=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_CAPACITY") != "1", reason="explicit incident reservation and manual re-request gate")
def test_incident_capacity_keeps_recording_and_requires_manual_request(broker, kafka, tmp_path):
    asyncio.run(scenario(broker, tmp_path, archive_bootstrap=kafka, quota_pressure=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_REVIEW") != "1", reason="explicit restart and reordered camera command gate")
def test_review_fixes_with_replay_restart_and_real_archive(broker, kafka, tmp_path):
    asyncio.run(scenario(broker, tmp_path, archive_bootstrap=kafka, review_regressions=True))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_QUALITY") != "1", reason="explicit measured network profile gate")
@pytest.mark.parametrize("repeat", [1, 2, 3])
def test_repeated_camera_quality_profile(broker, tmp_path, repeat):
    asyncio.run(scenario(broker, tmp_path, quality_repeat=repeat))


@pytest.mark.skipif(os.environ.get("RUN_LIVE_FANOUT") != "1", reason="explicit measured reader fanout gate")
def test_same_camera_reader_fanout_bytes(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, fanout=True))


async def scenario(broker, tmp_path, archive_bootstrap=None, media_outage=False, soak_seconds=None, uplink_kbit=None, pending_start=False, shared_uplink=False, server_revoke=False, export_failure=False, quota_pressure=False, review_regressions=False, quality_repeat=None, fanout=False, signal_bootstrap=None):
    from nuscenes.nuscenes import NuScenes
    from playwright.async_api import async_playwright
    run_id = uuid.uuid4().hex[:12]
    evidence = ROOT / "data/live-validation" / run_id
    evidence.mkdir(parents=True)
    report = {"run_id": run_id, "passed": False, "environment": "local Docker and Chromium; not cellular/cloud latency"}
    def phase(value):
        report["phase"] = value
        print("LIVE_GATE=" + value, flush=True)
        (evidence / "progress.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
    source = ROOT / "data/nuscenes"
    if soak_seconds:
        from tests.live_synthetic_support import synthetic_events, synthetic_calibration
        scene = dict(name="synthetic-duration-test", token="synthetic-duration-test")
        event_source = lambda: synthetic_events(soak_seconds + 20)
        calibration = synthetic_calibration()
        report["source_kind"] = "synthetic moving images; not continuous nuScenes driving"
    else:
        nusc = NuScenes(version="v1.0-trainval", dataroot=str(source), verbose=False)
        scene_name = os.environ.get("FLEET_LIVE_TEST_SCENE", "scene-0886" if signal_bootstrap else "scene-0535")
        scene = next((s for s in nusc.scene if s["name"] == scene_name), None)
        assert scene is not None, f"nuScenes fixture {scene_name} is missing; set FLEET_LIVE_TEST_SCENE to a complete local scene"
        event_source = lambda: iter_scene_events(nusc, scene, "vehicle-1")
        calibration = scene_calibration(nusc, scene)
        report["source_kind"] = f"nuScenes {scene_name}"
        if signal_bootstrap:
            from nuscenes.can_bus.can_bus_api import NuScenesCanBus
            can = NuScenesCanBus(str(source))
            overlay_events = [e for e in iter_scene_events(nusc, scene, "vehicle-1", can)
                              if e.channel in ("vehicle_monitor", "steeranglefeedback", "pose",
                                               "/camera/CAM_FRONT", "/camera/CAM_BACK")]
            event_source = lambda: iter(overlay_events)
        if quality_repeat or fanout:
            from tests.live_quality_support import repeated_camera_events
            original_events = list(iter_scene_events(nusc, scene, "vehicle-1"))
            duration = 150 if fanout else 100
            event_source = lambda: repeated_camera_events(original_events, duration)
            report["source_kind"] = f"nuScenes {scene_name} front/back cameras and structured events repeated for {duration}s; not continuous driving"
            report["quality_repeat"] = quality_repeat
    control_port, http_port, udp_port, media_api_port, ui_port = [free_port() for _ in range(5)]
    media_url = f"http://127.0.0.1:{http_port}"
    ui_url = f"http://127.0.0.1:{ui_port}"
    config = tmp_path / "media.yml"
    tcp_address = '""' if quality_repeat else f':{udp_port}'
    config.write_text(f"""logLevel: warn
api: yes
apiAddress: :9997
authMethod: http
authHTTPAddress: http://host.docker.internal:{control_port}/internal/live/media-auth
authHTTPExclude:
  - action: api
webrtcAddress: :8889
webrtcLocalUDPAddress: :{udp_port}
webrtcLocalTCPAddress: {tcp_address}
webrtcIPsFromInterfaces: no
webrtcAdditionalHosts: [127.0.0.1]
webrtcAllowOrigins: [{ui_url}]
rtsp: no
rtmp: no
hls: no
srt: no
paths:
  all_others:
    overridePublisher: no
""")
    container = "fleet-live-test-" + run_id
    stop = threading.Event()
    replay_errors = []
    replay_thread = None
    runner = None
    vite = None
    observer = None
    proxy = "fleet-live-quality-proxy-" + run_id if quality_repeat else None
    try:
        with ExitStack() as resources:
            services = bridge = writer = bridge_conn = uploader = None
            if archive_bootstrap:
                from tests.webots_raw_pipeline_support import clip_services
                archive = report["archive"] = dict(files=[], cleanup_errors=[])
                services = resources.enter_context(clip_services(broker=broker, bootstrap=archive_bootstrap,
                    topic="telemetry.records", vehicle="vehicle-1", tmp_path=tmp_path,
                    evidence_dir=evidence, run_id=run_id, raw_report=archive))
            if archive_bootstrap or signal_bootstrap:
                from fleetsentinel_ingest.mqtt_runtime import KafkaWriter
                from fleetsentinel_ingest.mqtt_bridge import Bridge
                bridge_conn = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
                resources.callback(bridge_conn.close)
                writer = KafkaWriter(archive_bootstrap or signal_bootstrap)
                resources.callback(writer.close)
                bridge = Bridge(writer, bridge_conn.publish)
            edge_conn = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/command", "fleet/v1/vehicle-1/ack/+", "fleet/v1/vehicle-1/clip/response"])
            operator = connect(broker, "command-service", LIVE_TOPICS)
            resources.callback(edge_conn.close)
            resources.callback(operator.close)
            store = resources.enter_context(TelemetryStore(tmp_path / "edge.sqlite", "vehicle-1"))
            raw = RawStore(store, tmp_path / "raw", max_bytes=2 * 1024**3,
                           incident_max_bytes=600 * 1024**2 if quota_pressure else 1536 * 1024**2)
            report["storage_limits"] = raw.incident_usage()
            collector_type = Collector
            if signal_bootstrap:
                from tests.live_overlay_support import OperatorEventCollector
                collector_type = OperatorEventCollector
            collector = collector_type(store, Policy(channels=("*",)), raw_store=raw)
            if services:
                from fleetsentinel_ingest.clip_mqtt import MqttClipTransport
                from fleetsentinel_ingest.clip_upload import ClipUploader
                uploader = ClipUploader(store, raw, MqttClipTransport(edge_conn, "vehicle-1", object_ca=services.pki / "ca/ca.crt"))
                collector.clip_uploader = uploader
                uploader.start()
                resources.callback(uploader.close)
            prior_recorder = prior_file = None
            if quota_pressure:
                # An existing OPEN incident reserves its maximum growth. The
                # prior payload is explicitly synthetic, separate from nuScenes.
                prior_recorder = RawRecorder(raw, scene_id="prior-budget-fixture", rotation_bytes=raw.incident_max_bytes)
                prior_recorder.append(1, "/camera/CAM_FRONT", b"prior-protected-original")
                prior_file = raw.request_clip("prior-incident", 1, 2)["file_ids"][0]
                resources.callback(prior_recorder.close)
                assert raw.incident_usage()["allocated_bytes"] == raw.incident_max_bytes
                report["capacity_pressure_kind"] = "prior incident open-file reservation; payload is a small synthetic fixture"
            exports = RawExports(raw, source_context={"source": report["source_kind"],
                "perception_source": "unavailable" if soak_seconds else "dataset_annotations"})
            if export_failure:
                input_messages = exports._input_messages
                failed_once = set()
                def fail_after_first_video_message(request, start, end, camera):
                    for message in input_messages(request, start, end, camera):
                        yield message
                        if camera and request not in failed_once:
                            failed_once.add(request)
                            raise OSError("injected export storage failure")
                exports._input_messages = fail_after_first_video_message
            collector.raw_exports = exports
            exports.start()
            resources.callback(exports.close)
            live = LiveEdge(store, media_url, transport=uploader.transport if uploader else None)
            collector.live_edge = live
            resources.callback(live.close)
            recorder = RawRecorder(raw, scene_id=scene["token"], calibration=calibration)
            resources.callback(recorder.close)
            player = SceneReplay(event_source(), collector, recorder,
                                 source_id=scene["token"], dataroot=source,
                                 epoch_us=time.time_ns() // 1000, monotonic_us=time.monotonic_ns() // 1000,
                                 live_edge=live)
            runtime = EdgeRuntime(collector, edge_conn, queue.Queue())
            control = LiveControl(tmp_path / "control.sqlite", operator, media_url,
                                  media_api_url=f"http://127.0.0.1:{media_api_port}")
            runner = web.AppRunner(control.app(), access_log=None)
            await runner.setup()
            resources.callback(control.task.cancel)
            await web.TCPSite(runner, "127.0.0.1", control_port).start()
            udp_mapping = [] if quality_repeat else ["-p", f"127.0.0.1:{udp_port}:{udp_port}/udp"]
            run("docker", "run", "-d", "--rm", "--name", container,
                "-p", f"127.0.0.1:{http_port}:8889", "-p", f"127.0.0.1:{media_api_port}:9997",
                *udp_mapping, "-p", f"127.0.0.1:{udp_port}:{udp_port}/tcp",
                "-v", f"{config}:/mediamtx.yml:ro", "--memory", "256m", "bluenviron/mediamtx:1.15.4")
            if quality_repeat:
                media_ip = run("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container)
                run("docker", "run", "-d", "--rm", "--cap-add", "NET_ADMIN", "--name", proxy,
                    "-p", f"127.0.0.1:{udp_port}:{udp_port}/udp", "--memory", "128m",
                    "fleet-live-quality-network", str(udp_port), media_ip)
                proxy_ip = run("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", proxy)
                # Prevent ICE's peer-reflexive/direct path from bypassing the test hop.
                # This rule exists only inside this test-owned media namespace.
                run("docker", "run", "--rm", "--cap-add", "NET_ADMIN", "--network", "container:"+container,
                    "--entrypoint", "iptables", "fleet-live-quality-network", "-A", "OUTPUT",
                    "-p", "udp", "--dport", "53", "-j", "ACCEPT")
                run("docker", "run", "--rm", "--cap-add", "NET_ADMIN", "--network", "container:"+container,
                    "--entrypoint", "iptables", "fleet-live-quality-network", "-A", "OUTPUT",
                    "-p", "udp", "!", "-d", proxy_ip, "-j", "DROP")
            vite_log = resources.enter_context((evidence / "vite.log").open("w"))
            vite = subprocess.Popen([str(ROOT / "frontend/node_modules/.bin/vite"), "--host", "127.0.0.1", "--port", str(ui_port), "--strictPort"],
                                    cwd=ROOT / "frontend", stdout=vite_log, stderr=subprocess.STDOUT,
                                    env={**os.environ, "VITE_LIVE_API": f"http://127.0.0.1:{control_port}"})
            async with ClientSession() as http:
                async def ready():
                    try:
                        async with http.get(ui_url + "/live.html") as response:
                            return response.status == 200
                    except OSError:
                        return False
                await wait_for(ready)
            live.start()
            async with async_playwright() as playwright:
                # Bundled Chromium headless shell excludes H.264 on macOS.
                # Use branded Chrome with a fresh temporary profile, never the
                # user's running browser/profile. Verify the actual codec below.
                browser = await playwright.chromium.launch(channel="chrome")
                browser_b = await playwright.chromium.launch(channel="chrome")
                pid_a, pid_b = await owned_browser_pid(browser), await owned_browser_pid(browser_b)
                if quality_repeat:
                    report['browser_versions'] = [browser.version, browser_b.version]
                try:
                    # Separate processes model two remote operators. Two tabs in
                    # one browser would measure background-tab throttling instead.
                    a, b = await browser.new_page(), await browser_b.new_page()
                    assert await a.evaluate("RTCRtpReceiver.getCapabilities('video').codecs.some(c => c.mimeType === 'video/H264')"), "browser must support H.264"
                    errors = []
                    media_errors = []
                    async def response_seen(response):
                        if response.url.startswith(media_url) and response.status >= 400:
                            try:
                                media_errors.append({"status": response.status, "body": (await response.text())[:500]})
                            except Exception:
                                pass
                    for page in (a, b):
                        await page.add_init_script("""window.liveTestPeers = [];
                            const NativePeer = window.RTCPeerConnection;
                            window.RTCPeerConnection = class extends NativePeer {
                                constructor(...args) { super(...args); window.liveTestPeers.push(this); }
                            };""")
                        page.on("pageerror", lambda error: errors.append(str(error)))
                        page.on("response", response_seen)
                        await page.goto(ui_url + "/live.html?vehicle=vehicle-1&view=live")
                    if quality_repeat:
                        from tests.live_quality_support import QualityObserver
                        observer = QualityObserver(run_id, evidence, live, {'front': a, 'back': b},
                            (pid_a, pid_b), container, proxy, report)
                        await observer.start()
                    if pending_start:
                        edge_conn.close()
                        began_wait = time.monotonic()
                        await a.get_by_role("button", name="라이브 시작", exact=True).click()
                        async def timed_out():
                            return "30초 동안 연결되지 않아" in await a.get_by_role("status").inner_text()
                        await wait_for(timed_out, seconds=35)
                        report["offline_start_timeout_ms"] = (time.monotonic() - began_wait) * 1000
                        assert 29_500 <= report["offline_start_timeout_ms"] <= 32_000
                        assert not control.sessions.desired("vehicle-1")
                        assert not live.status()["cameras"]
                        await a.screenshot(path=str(evidence / "start-timeout.png"))
                        edge_conn = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/command", "fleet/v1/vehicle-1/ack/+"])
                        resources.callback(edge_conn.close)
                        runtime = EdgeRuntime(collector, edge_conn, queue.Queue())
                    # Reset both replay clocks only when the viewers are ready.
                    player.start_us = time.monotonic_ns() // 1000
                    player.state["epoch_us"] = time.time_ns() // 1000
                    player.state["time_segments"] = [dict(from_index=0, epoch_us=player.state["epoch_us"])]
                    def produce():
                        try:
                            while not stop.is_set():
                                now = time.time_ns() // 1_000_000
                                if bridge:
                                    bridge_conn.drain(bridge.receive)
                                    writer.poll()
                                runtime.tick(now, time.monotonic_ns() // 1_000_000)
                                player.tick(now, time.monotonic_ns() // 1000)
                                time.sleep(.003)
                        except BaseException as exc:
                            replay_errors.append(repr(exc))
                    replay_thread = threading.Thread(target=produce, daemon=True)
                    replay_thread.start()
                    def stop_replay():
                        stop.set()
                        replay_thread.join(timeout=10)
                        if replay_thread.is_alive():
                            raise RuntimeError("replay thread did not stop")
                    resources.callback(stop_replay)
                    await asyncio.sleep(.5)
                    if pending_start:
                        await asyncio.sleep(1)
                        assert not control.sessions.desired("vehicle-1")
                        assert not json.loads(store.get_meta("live_desired") or "{}").get("channels")
                        assert not any(c.get("state") == "STREAMING" for c in live.status()["cameras"].values())
                        report["late_reconnect_started_live"] = False
                    await a.get_by_role("button", name="라이브 시작", exact=True).click()
                    async def first(page):
                        value = await page.get_by_test_id("live-metrics").get_attribute("data-first-ms")
                        return float(value) if value else None
                    try:
                        report["first_a_ms"] = await wait_for(lambda: first(a))
                    except AssertionError:
                        import faulthandler
                        with (evidence / "threads.txt").open("w") as traces:
                            faulthandler.dump_traceback(file=traces)
                        report.update(live=live.status(), admitted=dict(player.counts),
                                      lag_ms=player.max_lag_us / 1000,
                                      browser_status=await a.get_by_role("status").inner_text(),
                                      video=await a.locator("video").evaluate("v => ({width:v.videoWidth,ready:v.readyState,time:v.currentTime})"),
                                      browser_errors=errors, media_errors=media_errors)
                        await a.screenshot(path=str(evidence / "failed.png"))
                        raise
                    if fanout:
                        from tests.live_fanout_support import measure_fanout
                        phase("measure one, two, one readers with actual RTP counters")
                        report["fanout"] = await measure_fanout(live, b,
                            f"http://127.0.0.1:{media_api_port}", evidence, run_id)
                    await b.get_by_role("button", name="라이브 시작", exact=True).click()
                    report["first_b_ms"] = await wait_for(lambda: first(b))
                    report["same_camera_publishers"] = len(control.sessions.desired("vehicle-1"))
                    assert report["same_camera_publishers"] == 1
                    assert control.sessions.desired("vehicle-1")[0]["viewers"] == 2
                    if signal_bootstrap:
                        from tests.live_overlay_support import check_overlay
                        report["overlay"] = await check_overlay(a, overlay_events,
                            player.state["epoch_us"] - player.source_start, evidence)
                        assert collector.designated_us and not store.pending("event")
                        report["overlay"]["designated_event_us"] = collector.designated_us
                        assert not replay_errors and not errors
                    if review_regressions:
                        from tests.camera_switch_ordering_support import camera_ordering
                        report["camera_ordering"] = await camera_ordering(b, control)
                        stop_replay()
                        recorder.close()
                        old_counts = dict(player.counts)
                        old_frame = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                        # Reconstruct the source adapter from its durable cursor after
                        # a real interruption; media/control remain live independently.
                        await asyncio.sleep(2)
                        recorder = RawRecorder(raw, scene_id=scene["token"], calibration=calibration)
                        resources.callback(recorder.close)
                        player = SceneReplay(event_source(), collector, recorder, source_id=scene["token"],
                            dataroot=source, epoch_us=time.time_ns() // 1000,
                            monotonic_us=time.monotonic_ns() // 1000, live_edge=live)
                        player.counts = old_counts
                        stop.clear()
                        resumed_at = time.monotonic()
                        replay_thread = threading.Thread(target=produce, daemon=True)
                        replay_thread.start()
                        async def resumed_picture():
                            stamp = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                            return stamp > old_frame and 0 <= time.time_ns() / 1_000_000 - stamp / 1000 < 1000
                        await wait_for(resumed_picture, seconds=4)
                        report["source_restart"] = dict(interruption_seconds=2,
                            recovery_ms=(time.monotonic() - resumed_at) * 1000, time_segments=player.state["time_segments"])
                    if (uplink_kbit is None or shared_uplink) and not server_revoke:
                        await b.get_by_role("button", name="후방 카메라", exact=True).click()
                        await asyncio.sleep(1)
                        report["switch_b_ms"] = await wait_for(lambda: first(b))
                        assert len(control.sessions.desired("vehicle-1")) == 2
                    else:
                        report["switch_b_ms"] = 0
                        report["independent_camera_switch_tested"] = False
                    ages = []
                    captures = set()
                    for _ in range(25):
                        value = await a.get_by_test_id("live-metrics").get_attribute("data-age-ms")
                        captures.add(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                        if value:
                            ages.append(float(value))
                        await asyncio.sleep(.1)
                    report["age_a_ms"] = {"p50": sorted(ages)[int((len(ages)-1)*.5)],
                                          "p95": sorted(ages)[int((len(ages)-1)*.95)], "max": max(ages), "samples": len(ages)}
                    report["unique_a_frames_observed"] = len(captures)
                    report["max_frame_gap_a_ms"] = float(await a.get_by_test_id("live-metrics").get_attribute("data-max-gap-ms"))
                    report["setup_a_ms"] = json.loads(await a.get_by_test_id("live-metrics").get_attribute("data-setup"))
                    report["setup_b_ms"] = json.loads(await b.get_by_test_id("live-metrics").get_attribute("data-setup"))
                    assert len(captures) >= 8, "A stopped displaying while B watched"
                    if uplink_kbit:
                        async def tc(*args):
                            return await asyncio.to_thread(run, "docker", "run", "--rm", "--cap-add", "NET_ADMIN",
                                "--network", "container:" + container, "fleet-live-network-test", *args)
                        report["bandwidth_before"] = live.status()
                        await tc("qdisc", "add", "dev", "eth0", "handle", "ffff:", "ingress")
                        try:
                            await tc("filter", "add", "dev", "eth0", "parent", "ffff:", "protocol", "ip", "u32",
                                "match", "ip", "protocol", "17", "0xff", "match", "ip", "dport", str(udp_port), "0xffff",
                                "police", "rate", f"{uplink_kbit}kbit", "burst", "40k", "drop", "flowid", ":1")
                            report["bandwidth_trace"] = []
                            for _ in range(7):
                                await asyncio.sleep(1)
                                stamp = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                                report["bandwidth_trace"].append(dict(
                                    cameras=live.status()["cameras"],
                                    picture_age_ms=time.time_ns() / 1_000_000 - stamp / 1000,
                                    receiver=await a.evaluate("""async () => {
                                      const pc = window.liveTestPeers.at(-1);
                                      return [...(await pc.getStats()).values()].filter(s => s.type === 'inbound-rtp');
                                    }""")))
                            report["bandwidth_limited"] = live.status()
                            report["bandwidth_tc_stats"] = await tc("-s", "filter", "show", "dev", "eth0", "parent", "ffff:")
                            stamp = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                            report["bandwidth_picture_age_ms"] = time.time_ns() / 1_000_000 - stamp / 1000
                            target = live.status()["cameras"]["CAM_FRONT"]["encoder_bitrate_bps"]
                            assert target < uplink_kbit * 1000, report["bandwidth_limited"]
                            assert target < report["bandwidth_before"]["cameras"]["CAM_FRONT"]["encoder_bitrate_bps"] / 2
                            limited_frames = set()
                            limited_back_frames = set()
                            back_ages = []
                            for _ in range(6):
                                stamp = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                                limited_frames.add(stamp)
                                assert time.time_ns() / 1_000_000 - stamp / 1000 < 1000
                                if shared_uplink:
                                    back_stamp = int(await b.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                                    limited_back_frames.add(back_stamp)
                                    back_ages.append(time.time_ns() / 1_000_000 - back_stamp / 1000)
                                    assert back_ages[-1] < 1000
                                await asyncio.sleep(.2)
                            assert len(limited_frames) >= 3, "rate changed but the limited-link picture froze"
                            report["bandwidth_unique_frames"] = len(limited_frames)
                            if shared_uplink:
                                assert len(limited_back_frames) >= 3
                                assert len(control.sessions.desired("vehicle-1")) == 2
                                assert len({e.target_bitrate for e in live.publishers.values()}) == 1
                                report["bandwidth_back"] = dict(unique_frames=len(limited_back_frames), max_age_ms=max(back_ages),
                                    common_encoder_bitrate_bps=next(iter(live.publishers.values())).target_bitrate)
                        finally:
                            await tc("qdisc", "del", "dev", "eth0", "ingress")
                    if quality_repeat:
                        from tests.live_quality_support import run_network_profile
                        phase("quality profile: baseline 15s, impaired 30s, restored 30s")
                        await run_network_profile(observer, proxy, media_ip, udp_port, run)
                        assert not player.done, "source ended before network recovery measurement"
                        await observer.stop()
                        observer = None
                        assert report['quality']['valid'], report['quality']
                    if soak_seconds:
                        import resource
                        import sys
                        started = time.monotonic()
                        ages_a, ages_b, rss = [], [], []
                        previous_a = previous_b = 0
                        until = started + soak_seconds
                        while time.monotonic() < until:
                            await asyncio.sleep(.5)
                            current_stamps = []
                            for page, target in ((a, ages_a), (b, ages_b)):
                                stamp = int(await page.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                                target.append(time.time_ns() / 1_000_000 - stamp / 1000)
                                current_stamps.append(stamp)
                            assert current_stamps[0] > previous_a and current_stamps[1] > previous_b, "long-running viewer froze"
                            previous_a, previous_b = current_stamps
                            memory = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                            rss.append(memory if sys.platform == "darwin" else memory * 1024)
                            if len(rss) % 60 == 0:
                                phase(f"synthetic live running {time.monotonic() - started:.0f}s")
                        gap_a = float(await a.get_by_test_id("live-metrics").get_attribute("data-max-gap-ms"))
                        gap_b = float(await b.get_by_test_id("live-metrics").get_attribute("data-max-gap-ms"))
                        report["soak"] = dict(source_seconds=soak_seconds + 20, simultaneous_view_seconds=time.monotonic()-started,
                            age_a_p50_ms=sorted(ages_a)[int((len(ages_a)-1)*.5)], age_b_p50_ms=sorted(ages_b)[int((len(ages_b)-1)*.5)],
                            age_a_p95_ms=sorted(ages_a)[int(len(ages_a)*.95)], age_b_p95_ms=sorted(ages_b)[int(len(ages_b)*.95)],
                            age_a_max_ms=max(ages_a), age_b_max_ms=max(ages_b), gap_a_max_ms=gap_a, gap_b_max_ms=gap_b,
                            process_peak_rss_bytes=max(rss), samples_per_viewer=len(ages_a))
                        assert max(ages_a + ages_b) < 1000, report["soak"]
                        assert max(gap_a, gap_b) < 500, report["soak"]
                        assert max(rss) < 1024**3, "synthetic duration-test process exceeded 1GiB guardrail"
                    if media_outage:
                        before_outage = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                        raw_before_outage = player.counts["raw"]
                        # Pause only this test's media relay. Vehicle collection,
                        # MQTT commands and storage keep running during the gap.
                        await asyncio.to_thread(run, "docker", "pause", container)
                        try:
                            await asyncio.sleep(5)
                            assert "지연" in await a.get_by_role("status").inner_text()
                            report["outage_raw_admission"] = player.counts["raw"]
                            assert player.counts["raw"] > raw_before_outage, "media outage blocked durable acquisition"
                        finally:
                            await asyncio.to_thread(run, "docker", "unpause", container)
                        recovered_at = time.monotonic()
                        async def current_picture():
                            stamp = int(await a.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                            age = time.time_ns() / 1_000_000 - stamp / 1000
                            display_age = float(await a.get_by_test_id("live-metrics").get_attribute("data-age-ms"))
                            return stamp > before_outage and 0 <= age < 1000 and -50 <= display_age < 1000
                        await wait_for(current_picture, seconds=3)
                        report["outage_recovery_ms"] = (time.monotonic() - recovered_at) * 1000
                        report["outage_duration_seconds"] = 5
                        assert player.counts["raw"] >= report["outage_raw_admission"]
                    incident_files = set()
                    if signal_bootstrap:
                        incident = raw.request_status(f"anomaly-{store.boot_id}-{collector.designated_us}")
                        incident_files.update(incident["file_ids"])
                    assert all(f["id"] in incident_files for f in raw.pending_files()), "viewing alone selected original uploads"
                    report["raw_uploads_selected_by_viewing"] = 0
                    if services:
                        assert not services.s3.list_objects_v2(Bucket="fleet-raw").get("Contents")
                    await a.get_by_role("button", name="영상 구간 저장", exact=True).click()
                    await a.get_by_role("button", name="분석용 구간 저장", exact=True).click()
                    async def saved_on_vehicle():
                        with store.lock:
                            rows = store.db.execute("SELECT id,state FROM raw_exports").fetchall()
                        return rows if len(rows) == 2 else None
                    requested = await wait_for(saved_on_vehicle)
                    # Independent request-time input snapshot for context completeness.
                    with store.lock:
                        context_source = list(store.db.execute("SELECT kind,payload FROM ring"))
                    expected_context = []
                    for kind, payload in context_source:
                        if kind != "perception":  # Signal context now comes from the original MCAP.
                            continue
                        stamp = protobuf_row(kind, payload)["sensor_time"]
                        expected_context.append((stamp, "/context/" + kind,
                                                 hashlib.sha256(protobuf_bytes(payload)).hexdigest()))
                    assert store.db.execute("SELECT COUNT(*) FROM raw_export_context").fetchone()[0] == 0
                    report["context_payload_copies"] = 0
                    assert all(state == ("REJECTED" if quota_pressure else "QUEUED") for _, state in requested)
                    assert raw.diagnostics()["pinned_files"] > 0
                    assert all(f["id"] in incident_files for f in raw.pending_files()), "export packaging/upload competed with live"
                    before = int(await b.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                    if server_revoke:
                        sid = control.sessions.db.execute("SELECT id FROM live_viewers ORDER BY started_ms LIMIT 1").fetchone()[0]
                        frozen_view = control.view(sid)
                        async def frozen_heartbeat(route):
                            if route.request.method == "PATCH":
                                await route.fulfill(status=200, content_type="application/json", body=json.dumps(frozen_view))
                            else:
                                await route.continue_()
                        await a.route("**/api/live/views/" + sid, frozen_heartbeat)
                        # Keep the browser unaware of the revocation. Only the
                        # server's media kick can terminate this established feed.
                        control.sessions.stop(sid)
                        control.sync("vehicle-1")
                        await control._revoke_media()
                        await asyncio.sleep(.5)
                        revoked_stamp = await a.get_by_test_id("live-metrics").get_attribute("data-capture-us")
                        await asyncio.sleep(1)
                        assert await a.get_by_test_id("live-metrics").get_attribute("data-capture-us") == revoked_stamp
                        assert int(await b.get_by_test_id("live-metrics").get_attribute("data-capture-us")) > before
                        assert len(control.sessions.desired("vehicle-1")) == 1
                        report["server_revoked_only_one_reader"] = True
                    await a.get_by_role("button", name="시청 종료", exact=True).click()
                    await asyncio.sleep(1)
                    after = int(await b.get_by_test_id("live-metrics").get_attribute("data-capture-us"))
                    assert after > before, "stopping A stopped B's picture"
                    assert len(control.sessions.desired("vehicle-1")) == 1
                    await b.screenshot(path=str(evidence / "viewer-b.png"))
                    await b.get_by_role("button", name="시청 종료", exact=True).click()
                    assert not control.sessions.desired("vehicle-1")
                    if quota_pressure:
                        rejected_ids = [rid for rid, _ in requested]
                        assert all(exports.status(rid)["reason_code"] == "INCIDENT_CAPACITY" for rid in rejected_ids)
                        assert player.counts["raw"] > 500, "incident capacity blocked ordinary acquisition"
                        assert raw._path(prior_file, ".partial").read_bytes().find(b"prior-protected-original") >= 0
                        prior_recorder.close()
                        async def prior_stored():
                            with store.lock:
                                return store.db.execute("SELECT receipt FROM raw_files WHERE id=?", (prior_file,)).fetchone()[0]
                        await wait_for(prior_stored, seconds=60)
                        assert all(exports.status(rid)["state"] == "REJECTED" for rid in rejected_ids), "free space automatically retried rejected requests"
                        await a.get_by_role("button", name="같은 구간 다시 요청", exact=True).first.wait_for(timeout=8000)
                        await a.get_by_role("button", name="같은 구간 다시 요청", exact=True).first.click()
                        async def manual_accepted():
                            with store.lock:
                                rows = store.db.execute("SELECT id,state FROM raw_exports WHERE state!='REJECTED'").fetchall()
                            return rows if len(rows) == 1 else None
                        requested = await wait_for(manual_accepted)
                        report["capacity_manual_re_request"] = dict(rejected_requests=len(rejected_ids),
                            preserved_prior_file=True, automatic_retry=False, ordinary_raw_admitted=player.counts["raw"])
                    if export_failure:
                        await a.get_by_role("button", name="저장 재시도", exact=True).wait_for(timeout=8000)
                        failed = [exports.status(rid) for rid, _ in requested if exports.status(rid)["state"] == "FAILED"]
                        assert len(failed) == 1
                        failed_id = failed[0]["request_id"]
                        abandoned = set(failed[0]["file_ids"])
                        assert abandoned and not abandoned.intersection(f["id"] for f in raw.pending_files())
                        with store.lock:
                            assert store.db.execute("SELECT COUNT(*) FROM raw_export_inputs WHERE request_id=?", (failed_id,)).fetchone()[0] > 0
                        await a.get_by_role("button", name="저장 재시도", exact=True).click()
                        async def retry_delivered():
                            receipt = control.commands.db.execute("""SELECT reported FROM commands
                                WHERE json_extract(desired,'$.type')='raw_export_retry'
                                AND json_extract(desired,'$.request_id')=?""", (failed_id,)).fetchone()
                            if not receipt or not receipt[0]:
                                return False
                            value = json.loads(receipt[0])
                            assert value["status"] == "applied", value
                            return True
                        await wait_for(retry_delivered)
                    async def exports_ready():
                        states = [exports.status(rid) for rid, _ in requested]
                        assert all(s["state"] != "FAILED" for s in states), states
                        return states if all(s["state"] in ("READY", "COMPLETED") for s in states) else None
                    # Fanout measures three full windows after a 40s warm-up;
                    # its 150s input ends later than the short archive scenario.
                    export_states = await wait_for(exports_ready, seconds=60 if fanout else 30)
                    if export_failure:
                        with store.lock:
                            assert store.db.execute("SELECT COUNT(*) FROM raw_exports").fetchone()[0] == 2
                        assert abandoned.isdisjoint(exports.status(failed_id)["file_ids"])
                        assert all(not raw._path(fid, ".partial").exists() and not raw._path(fid).exists() for fid in abandoned)
                        report["browser_retry_reused_protected_snapshot"] = True
                    async def source_finished():
                        assert not replay_errors, replay_errors
                        return player.done
                    await wait_for(source_finished, seconds=60 if fanout else 30)
                    if services:
                        async def saved_on_server():
                            states = [exports.status(rid) for rid, _ in requested]
                            return states if all(s["state"] == "COMPLETED" for s in states) and not store.pending() and not store.scheduled() else None
                        export_states = await wait_for(saved_on_server, seconds=180)
                        # The UI must see server-confirmed completion while the
                        # vehicle command loop is still available for polling.
                        await a.get_by_text("서버 저장 완료", exact=False).first.wait_for(timeout=8000)
                    stop_replay()
                    # Audit the complete scene, not just the previewed interval.
                    events = list(event_source())
                    segments = player.state["time_segments"]
                    expected = sorted((e.sensor_time + next(segment["epoch_us"] for segment in reversed(segments)
                                                           if segment["from_index"] <= index) - events[0].sensor_time,
                                       e.channel, hashlib.sha256(e.raw_bytes(source)).hexdigest())
                                      for index, e in enumerate(events) if e.kind == "raw")
                    def read_originals(paths):
                        rows = []
                        for path in paths:
                            with path.open("rb") as stream:
                                rows.extend((m.log_time // 1000, c.topic, hashlib.sha256(m.data).hexdigest())
                                            for _, c, m in make_reader(stream).iter_messages())
                        return sorted(rows)
                    with store.lock:
                        original_paths = [raw._path(r[0]) for r in store.db.execute(
                            "SELECT id FROM raw_files WHERE json_extract(metadata,'$.export_request') IS NULL AND state='CLOSED' AND json_extract(metadata,'$.scene_id')=?", (scene["token"],))]
                    actual = read_originals(original_paths)
                    original_signals = [r for r in actual if r[1] == SIGNAL_TOPIC]
                    assert [r for r in actual if r[1] != SIGNAL_TOPIC] == expected, (
                        "original sensor messages differ in time, topic or payload hash")
                    if any(e.kind == "signal" and e.channel == "ego_pose" for e in events):
                        assert original_signals, "recorded originals are missing synced signal context"
                    report["original_scene_audit"] = dict(messages=len(actual), channels=dict(Counter(r[1] for r in actual)), exact_match=True)
                    report["exports"] = []
                    for exported in export_states:
                        lo, hi = exported["requested"]
                        desired = [r for r in expected if lo <= r[0] < hi and
                                   (exported["mode"] == "analysis" or r[1] == "/camera/" + exported["camera"])]
                        output = read_originals([raw._path(fid) for fid in exported["file_ids"]])
                        sensors = [r for r in output if not r[1].startswith("/context/")]
                        assert sensors == desired, "export changed original bytes or window"
                        if exported["mode"] == "analysis":
                            assert sorted(r for r in output if r[1].startswith("/context/")) == sorted(
                                r for r in expected_context + original_signals if lo <= r[0] < hi), "analysis context differs in time, kind or payload hash"
                        assert exported["partial"] is (not bool(soak_seconds or quality_repeat or fanout)), "retained history coverage is incorrect"
                        report["exports"].append(dict(mode=exported["mode"], state=exported["state"],
                            original_messages=len(sensors), context_messages=len(output)-len(sensors), exact_match=True,
                            partial=exported["partial"], server_storage_verified=False))
                    if services:
                        from tests.live_archive_support import audit_archive
                        audit_states = list(export_states)
                        if quota_pressure:
                            receipt = json.loads(store.db.execute("SELECT receipt FROM raw_files WHERE id=?", (prior_file,)).fetchone()[0])
                            audit_states.append(dict(state=receipt["state"], objects=[dict(file_id=prior_file, **receipt)]))
                        await asyncio.to_thread(audit_archive, services, raw, store, audit_states, archive_bootstrap, report)
                        for item in report["exports"]:
                            item["server_storage_verified"] = True
                    else:
                        await a.get_by_text("원본 업로드·검증 대기", exact=False).first.wait_for(timeout=8000)
                    await a.screenshot(path=str(evidence / "exports-ready.png"), full_page=True)
                    assert not replay_errors and not errors
                    report.update(browser_errors=errors,
                                  admitted=dict(player.counts), replay_max_lag_ms=player.max_lag_us / 1000)
                    assert report["first_a_ms"] <= 2000
                    assert report["first_b_ms"] <= 2000
                    assert report["switch_b_ms"] <= 2000
                    assert report["age_a_ms"]["p95"] <= 1000
                    if not review_regressions:  # This scenario deliberately stops the source for two seconds.
                        assert report["max_frame_gap_a_ms"] <= 500
                    report["checks_passed"] = True
                    phase("checks complete")
                finally:
                    if observer:
                        await observer.stop()
                        observer = None
                    phase("closing viewer pages")
                    # Stop the polling pages before asking Chrome to terminate;
                    # a video-only run had no in-flight archive status requests.
                    await asyncio.wait_for(asyncio.gather(a.close(), b.close()), timeout=15)
                    phase("closing viewer A")
                    await close_owned_browser(browser, pid_a, "A", report)
                    phase("closing viewer B")
                    await close_owned_browser(browser_b, pid_b, "B", report)
                    phase("viewers closed")
            stop.set()
            if replay_thread:
                replay_thread.join(timeout=10)
            phase("closing control server")
            await asyncio.wait_for(runner.cleanup(), timeout=15)
            runner = None
            phase("control server closed")
        phase("vehicle workers closed")
    finally:
        if proxy:
            try:
                run("docker", "stop", "--time", "2", proxy)
            except subprocess.CalledProcessError:
                pass
        stop.set()
        if replay_thread:
            replay_thread.join(timeout=10)
        if runner:
            await asyncio.wait_for(runner.cleanup(), timeout=15)
        if vite:
            vite.terminate()
            try:
                vite.wait(timeout=10)
            except subprocess.TimeoutExpired:
                vite.kill()
                vite.wait(timeout=5)
        try:
            report["media_log"] = run("docker", "logs", "--tail", "30", container)
            run("docker", "stop", "--time", "2", container)
        except subprocess.CalledProcessError:
            pass
        report["replay_errors"] = replay_errors
        report["passed"] = bool(report.get("checks_passed") and report.get("phase") == "vehicle workers closed")
        (evidence / "result.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
