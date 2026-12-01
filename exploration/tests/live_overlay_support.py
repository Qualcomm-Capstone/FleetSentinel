"""Compare the visible dashboard values against the original, source-clock CAN rows."""
import asyncio
import math

from fleetsentinel_ingest.collection_policy import Collector


class OperatorEventCollector(Collector):
    """Designate one original CAN reading as important during live viewing."""
    designated_us = None

    def observe(self, row, *, now_ms=None, anomaly=False):
        designate = (self.designated_us is None and row["channel"] == "vehicle_monitor"
                     and bool(self.live_edge.status()["cameras"]))
        result = super().observe(row, now_ms=now_ms, anomaly=designate or anomaly)
        if designate:
            self.designated_us = row["sensor_time"]
        return result


async def check_overlay(page, events, clock_offset, evidence):
    expected = {"속도": {}, "조향": {}, "제동": {}}
    for e in events:
        if e.kind != "signal":
            continue
        stamp = e.sensor_time + clock_offset
        nums = e.row["values_num"]
        if e.channel == "pose":
            expected["속도"][stamp] = (math.hypot(*e.row["values_vec"]["vel"]) * 3.6, "km/h")
        elif e.channel == "steeranglefeedback":
            expected["조향"][stamp] = (math.degrees(nums["value"]), "°")
        elif e.channel == "vehicle_monitor":
            expected["속도"][stamp] = (nums["vehicle_speed"], "km/h")
            expected["조향"][stamp] = (nums["steering"], "°")
            expected["제동"][stamp] = (nums["brake"], "bar")

    panel = page.get_by_label("영상 시점 차량 신호")
    observed = set()
    ages = {name: [] for name in expected}
    for i in range(60):
        sample = await panel.evaluate("""el => ({
            frame: Number(el.dataset.captureUs),
            values: Array.from(el.querySelectorAll('div'), row => ({
                name: row.querySelector('dt').textContent,
                stamp: Number(row.querySelector('dd').dataset.sensorUs),
                text: row.querySelector('dd').firstChild.textContent.trim(),
                age: row.querySelector('small').textContent
            }))
        })""")
        frame = sample["frame"]
        if frame and frame not in observed:
            observed.add(frame)
            for value in sample["values"]:
                name, t = value["name"], value["stamp"]
                if not t:
                    assert value["text"] == "—"
                    continue
                number, unit = expected[name][t]
                assert value["text"].endswith(unit), value
                assert abs(float(value["text"].removesuffix(unit)) - number) <= .050001, value
                assert 0 <= frame - t <= 1_500_000
                age = (frame - t) / 1000
                assert value["age"] == (f"촬영 {math.ceil(age)} ms 전" if age else "촬영과 동시")
                ages[name].append(age)
        if i == 28:
            video_box = await page.locator(".live-picture").bounding_box()
            signal_box = await panel.bounding_box()
            rail = page.get_by_role("complementary", name="카메라 방향")
            rail_box = await rail.bounding_box()
            nav = await page.locator(".fc-header").bounding_box()
            assert abs(rail_box["x"] - nav["x"]) < 1
            assert abs(rail_box["y"] - nav["y"] - nav["height"]) < 1
            assert rail_box["y"] + rail_box["height"] >= await page.evaluate("document.documentElement.scrollHeight") - 1
            assert rail_box["x"] + rail_box["width"] <= video_box["x"]
            assert await rail.get_by_role("button").count() == 6
            assert await rail.get_by_role("button", name="전방 카메라", exact=True).get_attribute("aria-pressed") == "true"
            assert signal_box["x"] >= video_box["x"] + video_box["width"]
            await page.screenshot(path=str(evidence / "frame-signals-desktop.png"), full_page=True)
            await page.set_viewport_size({"width": 390, "height": 844})
        await asyncio.sleep(.075)
    for values in ages.values():
        assert len(values) >= 10 and len(values) >= len(observed) * .75, (ages, observed)
    assert await page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    video_box = await page.locator(".live-picture").bounding_box()
    signal_box = await panel.bounding_box()
    assert await page.get_by_role("combobox", name="카메라 선택").is_visible()
    assert await page.locator(".lc-camera-rail").is_hidden()
    assert signal_box["y"] >= video_box["y"] + video_box["height"]
    assert signal_box["y"] + signal_box["height"] <= 844
    await page.screenshot(path=str(evidence / "frame-signals-mobile.png"))
    return {"frames": len(observed), "signals": {
        name: {"matched": len(values), "p95_ms": sorted(values)[math.ceil(.95 * len(values)) - 1]}
        for name, values in ages.items()}}
