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
def test_shared_uplink_congestion(broker, tmp_path, monkeypatch):
    from tests.live_uplink import Uplink

    uplink = Uplink()
    uplink.install(monkeypatch)
    asyncio.run(scenario(broker, tmp_path, False, uplink))


async def scenario(broker, work, force_turn, uplink=None):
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
        control = LiveControl(work / "views.sqlite", operator, media_url, signaling=signal, uplink_bps=6_000_000 if uplink else 2_000_000)
        store = resources.enter_context(TelemetryStore(work / "edge.sqlite", "vehicle-1"))
        live = LiveEdge(store, media_url, signaling_url=signal.url)
        collector = Collector(store, live_edge=live)
        pump = EdgePump(store, vehicle.publish)
        image = io.BytesIO()
        Image.new("RGB", (960, 540), "blue").save(image, "JPEG")

        frames = [image.getvalue()]
        if uplink:
            from tests.live_uplink import moving_frames
            frames = moving_frames()

        async def source():
            index = 0
            while True:
                vehicle.drain(lambda topic, data: edge_receive(collector, pump, vehicle, topic, data))
                live.offer("CAM_FRONT", time.time_ns() // 1000, frames[index % len(frames)])
                index += 1
                await asyncio.sleep(.05)

        start_media_ui(resources, work, shutil.which("node"), ident,
                       control_port, media_port, api_port, udp_port, ui_port)
        runner = web.AppRunner(control.app(), access_log=None)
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
                    await page.add_init_script("""window.RTCPeerConnection = class extends RTCPeerConnection {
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
                if uplink:
                    second = await start()
                    await picture(second, "P2P")
                    await check_uplink(live, control, uplink, first, second, picture)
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


async def check_uplink(live, control, uplink, first, second, picture):
    pages = (first, second)

    def relay_active():
        return control.sessions.db.execute(
            "SELECT relay FROM live_channels WHERE vehicle=? AND camera=?",
            ("vehicle-1", "CAM_FRONT")).fetchone()[0]

    # Both viewers fit the 6 Mbps budget. No join, camera change or configuration
    # update occurs after this point, only the shared datagram rate changes.
    before = uplink.sent
    await asyncio.sleep(10)
    assert len(live.publishers) == 2 and not relay_active()
    assert (uplink.sent - before) * 8 / 10 > 1_100_000
    limited = time.monotonic()
    uplink.bps = 1_100_000
    switch = None
    for _ in range(100):
        await asyncio.sleep(.5)
        if not switch and relay_active():
            switch = time.monotonic()
        if switch and list(live.publishers) == [("CAM_FRONT", None)]:
            break
    assert switch and switch - limited >= 10
    assert uplink.dropped > 0
    assert list(live.publishers) == [("CAM_FRONT", None)]
    for page in pages:
        await picture(page, "MediaMTX")
    migrated = time.monotonic()
    before = [int(await page.get_by_test_id("live-metrics").get_attribute("data-frames")) for page in pages]
    await asyncio.sleep(8)
    for page, count in zip(pages, before):
        assert int(await page.get_by_test_id("live-metrics").get_attribute("data-frames")) > count + 7
    print(f"Shared uplink {uplink.bps} bps, {uplink.dropped} bytes dropped, "
          f"decision {switch-limited:.1f}s, both viewers on MediaMTX {migrated-limited:.1f}s")
