"""Measure real MediaMTX path counters and edge RTP bytes while readers join/leave."""
import asyncio
import json
import time

from aiohttp import ClientSession, web


async def measure_fanout(live, page_b, media_api, evidence, run_id):
    rows, summary = [], []
    metrics = [""]
    app = web.Application()
    async def scrape(request):
        return web.Response(text=metrics[0], content_type="text/plain")
    app.router.add_get("/metrics", scrape)
    server = web.AppRunner(app, access_log=None)
    await server.setup()
    await web.TCPSite(server, "0.0.0.0", 19110).start()
    try:
        # Let the production controller finish its startup bitrate ramp before
        # comparing audience counts, rather than changing the encoder for the test.
        await asyncio.sleep(40)
        async with ClientSession() as http:
            async def observe(expected):
                async with http.get(media_api + "/v3/paths/list") as response:
                    response.raise_for_status()
                    paths = (await response.json())["items"]
                active = [p for p in paths if p.get("ready")]
                assert len(active) == 1, active
                path = active[0]
                readers = len(path["readers"])
                if expected is not None:
                    assert readers == expected, path
                camera = live.status()["cameras"]["CAM_FRONT"]
                assert camera["state"] == "STREAMING"
                row = dict(time=time.time(), viewers=readers,
                    publisher_id=path["source"]["id"], stream=camera["stream"],
                    edge_bytes=camera["outbound_bytes"], relay_in_bytes=path["bytesReceived"],
                    relay_out_bytes=path["bytesSent"], target_bps=camera["encoder_bitrate_bps"])
                rows.append(row)
                mapping = dict(viewers="viewers", publishers=None, edge_bytes_total="edge_bytes",
                    relay_in_bytes_total="relay_in_bytes", relay_out_bytes_total="relay_out_bytes", target_bps="target_bps")
                metrics[0] = "\n".join(f'fleet_fanout_{key}{{run="{run_id}"}} {row[value] if value else 1}'
                    for key, value in mapping.items()) + "\n"
                return row

            for label, count in [("one", 1), ("two", 2), ("one_again", 1)]:
                if label == "two":
                    await page_b.get_by_role("button", name="라이브 시작", exact=True).click()
                elif label == "one_again":
                    await page_b.get_by_role("button", name="시청 종료", exact=True).click()
                # Exclude join/keyframe transients, retain a full scene-length window.
                # Keep scraping real counters during joins/leaves too. Holding
                # a stale counter here would invent a zero-rate dip in Grafana.
                for _ in range(6):
                    await observe(None)
                    await asyncio.sleep(.5)
                start = await observe(count)
                for _ in range(40):
                    await asyncio.sleep(.5)
                    await observe(count)
                end = rows[-1]
                elapsed = end["time"] - start["time"]
                result = dict(phase=label, viewers=count, seconds=elapsed,
                    edge_bps=(end["edge_bytes"]-start["edge_bytes"])*8/elapsed,
                    relay_in_bps=(end["relay_in_bytes"]-start["relay_in_bytes"])*8/elapsed,
                    relay_out_bps=(end["relay_out_bytes"]-start["relay_out_bytes"])*8/elapsed)
                result["fanout_ratio"] = result["relay_out_bps"]/result["relay_in_bps"]
                summary.append(result)
            assert len({r["publisher_id"] for r in rows}) == 1, "publisher was replaced"
            assert len({r["stream"] for r in rows}) == 1, "edge stream was replaced"
            assert len({r["target_bps"] for r in rows}) == 1, "quality changed during comparison"
            for result in summary:
                assert result["edge_bps"] > 100_000
                assert abs(result["fanout_ratio"] - result["viewers"]) < .15, result
            # The same scene repeats, allowing bitrate comparison across reader counts.
            assert max(r["edge_bps"] for r in summary)/min(r["edge_bps"] for r in summary) < 1.3
            return dict(phases=summary, publisher_count=1, publisher_identity_unchanged=True,
                begin=rows[0]["time"], end=rows[-1]["time"])
    finally:
        (evidence / "fanout-samples.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
        (evidence / "fanout-summary.json").write_text(json.dumps(summary, indent=2))
        await server.cleanup()
