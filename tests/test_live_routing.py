"""Real Chrome, aiortc, EMQX, Spring, coturn and MediaMTX. No dataset required."""
import asyncio
from contextlib import ExitStack
import io
import os
import secrets
import shutil
import time

import pytest
from aiohttp import web
from PIL import Image

from fleetsentinel_ingest.collection_policy import Collector
from fleetsentinel_ingest.live_control import LiveControl, LIVE_TOPICS
from fleetsentinel_ingest.live_media import LiveEdge
from fleetsentinel_ingest.mqtt_runtime import EdgePump, edge_receive
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from tests.live_services import signaling, start_media_ui, start_turn, port
from tests.test_mqtt_integration import broker, connect

pytestmark = pytest.mark.skipif(os.getenv("RUN_LIVE_ROUTING") != "1", reason="explicit Chrome and Docker gate")


def test_peer_and_bandwidth_handover(broker, tmp_path):
    asyncio.run(scenario(broker, tmp_path, False))


def test_forced_turn(broker, tmp_path, monkeypatch):
    # Local peers can still discover a peer-reflexive path when only Chrome
    # is constrained. Restrict the vehicle's real ICE agent to TURN as well.
    from functools import partial
    from aiortc import rtcicetransport
    from aioice.ice import TransportPolicy
    monkeypatch.setattr(rtcicetransport, "Connection",
                        partial(rtcicetransport.Connection, transport_policy=TransportPolicy.RELAY))
    asyncio.run(scenario(broker, tmp_path, True))


@pytest.mark.skipif(os.getenv("RUN_LIVE_CONGESTION") != "1", reason="explicit shared uplink gate")
@pytest.mark.parametrize(("duration", "blackout"), [(None, False), (1, False), (2, False), (2, True)],
                         ids=["continuous", "brief-1s", "brief-2s", "blackout-2s"])
def test_shared_uplink_congestion(broker, tmp_path, monkeypatch, duration, blackout):
    from tests.live_uplink import Uplink

    uplink = Uplink()
    uplink.install(monkeypatch)
    asyncio.run(scenario(broker, tmp_path, False, uplink, duration, blackout))


@pytest.mark.skipif(os.getenv("RUN_LIVE_CONGESTION") != "1", reason="explicit single receiver gate")
def test_single_receiver_congestion(broker, tmp_path, monkeypatch):
    from tests.live_uplink import Uplink

    uplink = Uplink()
    uplink.install(monkeypatch)
    asyncio.run(scenario(broker, tmp_path, False, uplink, single_receiver=True))


@pytest.mark.skipif(os.getenv("RUN_LIVE_CPU") != "1", reason="explicit process CPU benchmark")
def test_preview_cpu(broker, tmp_path, monkeypatch):
    from fleetsentinel_ingest.live_codec import LiveH264Encoder, PeerPacketizer

    calls = []
    # Pin the encoder so REMB updates cannot change the benchmark workload.
    monkeypatch.setattr(LiveH264Encoder, "target_bitrate",
                        property(lambda self: 1_000_000, lambda self, value: None))
    monkeypatch.setattr(PeerPacketizer, "target_bitrate", LiveH264Encoder.target_bitrate)
    original = LiveH264Encoder._encode_frame

    def counted(self, frame, force_keyframe=False):
        result = original(self, frame, force_keyframe)
        calls.append(id(self))
        return result

    monkeypatch.setattr(LiveH264Encoder, "_encode_frame", counted)
    asyncio.run(scenario(broker, tmp_path, False, cpu_calls=calls))


async def decoded(page):
    return await page.evaluate("""async () => {
        const stats = await window.testPc.getStats();
        const r = [...stats.values()].find(s => s.type === 'inbound-rtp' && s.kind === 'video');
        return [r.framesDecoded, r.frameWidth, r.bytesReceived, r.ssrc];
    }""")


async def measure_cpu(live, first, start, picture, calls):
    # Includes the synthetic source and control loop in this Python process.
    # Chrome, Spring, broker and MediaMTX run in separate processes.
    pages = [first]
    for viewers in (1, 2, 3):
        if viewers > 1:
            pages.append(await start())
            await picture(pages[-1], "P2P")
        await asyncio.sleep(5)
        for _ in range(3):
            before = [await decoded(page) for page in pages]
            calls.clear()
            start_wall, start_cpu = time.monotonic(), time.process_time()
            await asyncio.sleep(8)
            elapsed = time.monotonic() - start_wall
            cpu = 100 * (time.process_time() - start_cpu) / elapsed
            encoders, count = len(set(calls)), len(calls)
            after = [await decoded(page) for page in pages]
            fps = [round((a[0] - b[0]) / elapsed, 1) for a, b in zip(after, before)]
            print(f"viewers={viewers} cpu={cpu:.2f}% encoders={encoders} "
                  f"encodes/s={count / elapsed:.1f} decoded_fps={fps}", flush=True)
            assert len(live.publishers) == viewers and all(peer for _, peer in live.publishers)
            assert encoders == 1 and 15 <= count / elapsed <= 21
            assert min(fps) >= 15 and all(a[1] == 960 for a in after)
            assert all(a[2] > b[2] for a, b in zip(after, before))


async def scenario(broker, work, force_turn, uplink=None, duration=None, blackout=False, *, cpu_calls=None, single_receiver=False):
    from playwright.async_api import async_playwright
    ident = secrets.token_hex(6)
    control_port, media_port, api_port, udp_port, ui_port = [port() for _ in range(5)]
    with ExitStack() as resources:
        turn = start_turn(resources, ident)
        signal = resources.enter_context(signaling(work, **turn))
        operator = connect(broker, "command-service", LIVE_TOPICS)
        resources.callback(operator.close)
        vehicle = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/command"])
        resources.callback(vehicle.close)
        media_url = f"http://127.0.0.1:{media_port}"
        control = LiveControl(work / "views.sqlite", operator, media_url, signaling=signal, uplink_bps=6_000_000 if uplink or cpu_calls is not None else 2_000_000,
                              stream_bps=1_000_000 if cpu_calls is not None else 2_000_000)
        store = resources.enter_context(TelemetryStore(work / "edge.sqlite", "vehicle-1"))
        live = LiveEdge(store, media_url, publish=vehicle.publish, signaling_url=signal.url)
        collector = Collector(store, live_edge=live)
        pump = EdgePump(store, vehicle.publish)
        image = io.BytesIO()
        Image.new("RGB", (960, 540), "blue").save(image, "JPEG")

        frames = [image.getvalue()]
        if uplink or cpu_calls is not None:
            from tests.live_uplink import moving_frames
            frames = moving_frames((960, 540)) if cpu_calls is not None or single_receiver else moving_frames()

        async def source():
            index = 0
            while True:
                vehicle.drain(lambda topic, data: edge_receive(collector, pump, vehicle, topic, data))
                live.offer("CAM_FRONT", time.time_ns() // 1000, frames[index % len(frames)])
                index += 1
                await asyncio.sleep(.05)

        start_media_ui(resources, work, shutil.which("node"), ident,
                       control_port, media_port, api_port, udp_port, ui_port)
        # Do not wait for a full viewer lease when Chrome leaves SSE open at teardown.
        runner = web.AppRunner(control.app(), access_log=None, shutdown_timeout=2)
        await runner.setup()
        await web.TCPSite(runner, "127.0.0.1", control_port).start()
        live.start()
        resources.callback(live.close)
        task = asyncio.create_task(source())
        try:
            async with async_playwright() as playwright:
                browser = await playwright.chromium.launch(channel="chrome")

                async def start():
                    page = await browser.new_page()
                    await page.add_init_script("""window.routes = [];
                    window.EventSource = class extends EventSource {
                        constructor(url) {
                            super(url);
                            this.addEventListener("route_changed", () => window.routes.push(performance.now()));
                        }
                    };
                    window.RTCPeerConnection = class extends RTCPeerConnection {
                        constructor(config) {
                            super({...config, iceTransportPolicy:POLICY});
                            window.testPc = this;
                        }
                    };""".replace("POLICY", "'relay'" if force_turn else "'all'"))
                    await page.goto(f"http://127.0.0.1:{ui_port}/live.html?vehicle=vehicle-1&view=live")
                    await page.get_by_role("button", name="라이브 시작", exact=True).click()
                    return page

                async def picture(page, route):
                    try:
                        await page.locator(".lc-camera-id").filter(has_text=route).wait_for(timeout=24000)
                        await page.locator(".lc-video-badge.is-live").wait_for(timeout=5000)
                    except Exception:
                        print(await page.get_by_role("status").inner_text(), live.status())
                        print(await page.locator(".lc-camera-id").inner_text())
                        raise

                first = await start()
                await picture(first, "TURN" if force_turn else "P2P")
                if cpu_calls is not None:
                    await measure_cpu(live, first, start, picture, cpu_calls)
                elif uplink:
                    second = await start()
                    await picture(second, "P2P")
                    receive = control.receive
                    try:
                        if single_receiver:
                            await check_single_receiver(live, uplink, first, second, picture)
                        else:
                            await check_uplink(live, control, uplink, first, second, picture, duration, blackout)
                    finally:
                        control.receive = receive
                elif not force_turn:
                    # A dead connection must negotiate a fresh ICE session on the same lease.
                    await first.evaluate("window.original = window.testPc; window.original.close()")
                    await first.wait_for_function("window.testPc !== window.original && window.testPc.connectionState === 'connected'")
                    await picture(first, "P2P")
                    # Fail the first WHEP request for the existing viewer. Direct video
                    # must continue while the new viewer can already use the relay.
                    blocked = asyncio.Event()
                    async def interrupt(route):
                        blocked.set()
                        await route.abort()
                    await first.route("**/whep", interrupt)
                    second = await start()
                    await picture(second, "MediaMTX")
                    await asyncio.wait_for(blocked.wait(), timeout=12)
                    await picture(first, "P2P")
                    assert len(live.publishers) == 2
                    await first.unroute("**/whep", interrupt)
                    await picture(first, "MediaMTX")
                    for _ in range(100):
                        if list(live.publishers) == [("CAM_FRONT", None)]:
                            break
                        await asyncio.sleep(.05)
                    assert list(live.publishers) == [("CAM_FRONT", None)]
                    await second.get_by_role("button", name="시청 종료", exact=True).click()
                    await picture(first, "MediaMTX")
                await browser.close()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await runner.cleanup()


async def check_uplink(live, control, uplink, first, second, picture, duration, blackout):
    pages = (first, second)

    def relay_active():
        channel = control.sessions.db.execute(
            "SELECT relay FROM live_channels WHERE vehicle=? AND camera=?",
            ("vehicle-1", "CAM_FRONT")).fetchone()
        return bool(channel and channel[0])

    # Both viewers fit the 6 Mbps budget. No join, camera change or configuration
    # update occurs after this point, only the shared datagram rate changes.
    before = uplink.sent
    await asyncio.sleep(10)
    assert len(live.publishers) == 2 and not relay_active()
    assert (uplink.sent - before) * 8 / 10 > 1_100_000
    if duration == 1:
        # The FIFO can absorb 550 ms of traffic. A 1 s dip needs more
        # than 1.705 Mbps offered to actually drop any datagrams.
        for _ in range(24):
            before, start = uplink.sent, time.monotonic()
            await asyncio.sleep(1)
            offered = (uplink.sent - before) * 8 / (time.monotonic() - start)
            if offered >= 2_100_000:
                break
        assert offered >= 2_100_000, offered
        assert len(live.publishers) == 2 and not relay_active()
    decisions = []
    alerts = []
    receive = control.receive

    def track(topic, payload):
        if topic.endswith("/live/congestion"):
            alerts.append(time.monotonic())
        old = relay_active()
        receive(topic, payload)
        if not old and relay_active():
            decisions.append((time.monotonic(), topic))

    control.receive = track
    limited = time.monotonic()
    uplink.blackout = blackout
    uplink.bps = 1_100_000
    if duration:
        await asyncio.sleep(duration)
        uplink.bps = 0
        uplink.blackout = False
        await asyncio.sleep(12)
        print(f"{duration}s limit, blackout={blackout}, dropped={uplink.dropped}, decisions={decisions}")
        assert uplink.dropped > 0
        assert not alerts and not decisions and not relay_active()
        for page in pages:
            assert not await page.evaluate("window.routes.length")
            await picture(page, "P2P")
    else:
        samples = []
        for tick in range(100):
            await asyncio.sleep(.1)
            if decisions:
                break
            if tick % 10 == 9:
                with live.health_lock:
                    samples.append([(round(h.ratio, 2), len(h.cuts), bool(h.probe), h.level(time.monotonic()))
                                    for h in live.pressure.values()])
        print(f"decision={[(round(t-limited,2), topic) for t,topic in decisions]}, dropped={uplink.dropped}", flush=True)
        assert uplink.dropped > 0 and len(decisions) == 1, samples
        switch, topic = decisions[0]
        # The periodic report can race the alert at a live_sync boundary.
        assert topic.endswith(("/live/congestion", "/reported"))
        for _ in range(160):
            await asyncio.sleep(.1)
            if list(live.publishers) == [("CAM_FRONT", None)]:
                break
        assert list(live.publishers) == [("CAM_FRONT", None)]
        assert alerts and alerts[0] - limited < 10
        for page in pages:
            assert await page.evaluate("window.routes.length") > 0
            await picture(page, "MediaMTX")
        migrated = time.monotonic()
        print(f"Shared uplink {uplink.bps} bps, {uplink.dropped} bytes dropped, "
              f"decision {switch-limited:.2f}s, both viewers on MediaMTX {migrated-limited:.2f}s", flush=True)
    before = [int(await page.get_by_test_id("live-metrics").get_attribute("data-frames")) for page in pages]
    await asyncio.sleep(8)
    if duration:
        assert not alerts and not decisions and not relay_active()
        assert len(live.publishers) == 2
    for page, count in zip(pages, before):
        assert int(await page.get_by_test_id("live-metrics").get_attribute("data-frames")) > count + 7


async def check_single_receiver(live, uplink, first, second, picture):
    pages = (first, second)
    await asyncio.sleep(10)
    baseline = [await decoded(page) for page in pages]
    print("starting widths", [row[1] for row in baseline], "targets",
          [t.target_bitrate for t in live.publishers.values()], flush=True)
    assert [row[1] for row in baseline] == [960, 960], baseline
    assert list(live.layers) == [("CAM_FRONT", False)]
    uplink.only_ssrc = baseline[1][3]
    uplink.bps = 500_000
    widths = []
    for _ in range(16):
        await asyncio.sleep(1)
        current = [await decoded(page) for page in pages]
        widths.append([a[1] for a in current])
        assert [a[3] for a in current] == [a[3] for a in baseline], "unexpected peer restart"
        if len(widths) == 8:
            settled = current
            started, cpu = time.monotonic(), time.process_time()
    elapsed = time.monotonic() - started
    usage = 100 * (time.process_time() - cpu) / elapsed
    kbps = [round((a[2] - b[2]) * 8 / elapsed / 1000) for a, b in zip(current, settled)]
    frames = [a[0] - b[0] for a, b in zip(current, settled)]
    print(f"single receiver 500 kbps: widths={widths} kbps={kbps} decoded_frames={frames} "
          f"dropped={uplink.dropped} mixed_cpu={usage:.2f}%", flush=True)
    assert uplink.dropped > 0
    assert all(a == 960 for a, _ in widths)
    assert all(b == 640 for _, b in widths[-8:])
    assert min(frames) > 7 and kbps[0] > kbps[1] and 0 < kbps[1] <= 550
    assert len(live.layers) == 2
    for page in pages:
        assert not await page.evaluate("window.routes.length")
        await picture(page, "P2P")
    await second.get_by_role("button", name="시청 종료", exact=True).click()
    for _ in range(50):
        if list(live.layers) == [("CAM_FRONT", False)]:
            break
        await asyncio.sleep(.1)
    assert list(live.layers) == [("CAM_FRONT", False)]
    await picture(first, "P2P")
