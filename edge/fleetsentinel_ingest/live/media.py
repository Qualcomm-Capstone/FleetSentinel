"""On-demand WebRTC publishers consuming bounded latest-frame mailboxes.

Only the derived preview is resized/encoded. The durable source bytes are never
modified. A CRC-protected capture-time strip travels inside the encoded picture;
the UI crops it and reads it from the displayed frame. This keeps save anchors
correct across relay RTP timestamp rewriting, reconnects and frame drops.
"""
from __future__ import annotations

import asyncio
import binascii
from fractions import Fraction
import io
import json
import logging
import threading
import time
from urllib.parse import urljoin, urlsplit

from fleetsentinel_ingest.agent.worker import BackgroundWorker
from fleetsentinel_ingest.mqtt_contract import canonical
from fleetsentinel_ingest.live.rate import PeerPressure, UplinkRate
from fleetsentinel_ingest.live.sessions import peer_tag
from fleetsentinel_ingest.live.signaling import fetch_offer, signaling_origin

LOG = logging.getLogger(__name__)
MARKER_HEIGHT = 16
MARKER_CELL = 6


def stamp_preview(image, capture_us, *, low_bandwidth=False, captured_wall_us=None):
    from PIL import Image, ImageDraw
    image = image.convert("RGB")
    image.thumbnail((640, 360) if low_bandwidth else (960, 540))
    # Keep metadata legible even when the source image is very small.
    width = max(640, image.width)
    frame = Image.new("RGB", (width, image.height + MARKER_HEIGHT))
    frame.paste(image, ((width - image.width) // 2, MARKER_HEIGHT))
    body = b"FS" + int(capture_us).to_bytes(8, "big")
    cell = MARKER_CELL
    if captured_wall_us is not None:
        body = b"FT" + int(capture_us).to_bytes(8, "big") + int(captured_wall_us).to_bytes(8, "big")
        cell = 4
    packet = body + binascii.crc_hqx(body, 0xffff).to_bytes(2, "big")
    draw = ImageDraw.Draw(frame)
    for bit in range(len(packet) * 8):
        value = (packet[bit // 8] >> (7 - bit % 8)) & 1
        draw.rectangle((bit * cell, 0, (bit + 1) * cell - 1, MARKER_HEIGHT - 1),
                       fill=(255, 255, 255) if value else (0, 0, 0))
    return frame


def read_stamp(image):
    """Reference decoder also used by receiver integration tests."""
    timing = read_timing(image)
    return None if timing is None else timing[0]


def read_timing(image):
    rgb = image.convert("RGB")
    for cell, size, prefix in ((4, 20, b"FT"), (6, 12, b"FS")):
        if image.width < size * 8 * cell or image.height < MARKER_HEIGHT:
            continue
        data = bytearray(size)
        for bit in range(size * 8):
            pixel = rgb.getpixel((bit * cell + cell // 2, MARKER_HEIGHT // 2))
            data[bit // 8] |= int(sum(pixel) > 384) << (7 - bit % 8)
        if data[:2] == prefix and binascii.crc_hqx(data[:-2], 0xffff) == int.from_bytes(data[-2:], "big"):
            return (int.from_bytes(data[2:10], "big"),
                    int.from_bytes(data[10:18], "big") if prefix == b"FT" else None)
    return None


class LatestFrames:
    def __init__(self, clock=time.monotonic):
        self.lock = threading.Lock()
        self.frames = {}
        self.offered_at = {}
        self.clock = clock
        self.ended = False

    def offer(self, camera, capture_us, payload):
        with self.lock:
            self.frames[camera] = (capture_us, payload)
            self.offered_at[camera] = self.clock()

    def latest(self, camera, after):
        with self.lock:
            frame = self.frames.get(camera)
            return frame if frame and frame[0] > after else None


    def is_stale(self, camera, capture_us):
        with self.lock:
            frame = self.frames.get(camera)
            return (frame is None or frame[0] != capture_us
                    or self.clock() - self.offered_at[camera] > 1)


def validate_endpoints(media_url, signaling_url):
    if not isinstance(media_url, str) or (signaling_url is not None and not isinstance(signaling_url, str)):
        raise ValueError("invalid live endpoint")
    parsed = urlsplit(media_url)
    if parsed.scheme not in ("https", "http") or not parsed.hostname or parsed.username:
        raise ValueError("invalid configured media endpoint")
    if parsed.scheme == "http" and parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("non-loopback live signaling requires HTTPS")
    return signaling_origin(signaling_url) if signaling_url else None


class LiveEdge(BackgroundWorker):
    def __init__(self, store, media_url, *, transport=None, publish=None, ice_servers=(), signaling_url=None, source_clock="wall", encoder_backend="software"):
        self.signaling_url = validate_endpoints(media_url, signaling_url)
        if source_clock not in ("wall", "simulation"):
            raise ValueError("unknown live source clock")
        self.encoder_backend = encoder_backend
        self.source_clock = source_clock
        self.store, self.media_url, self.transport = store, media_url.rstrip("/"), transport
        self.ice_servers = tuple(ice_servers)
        self.mailbox = LatestFrames()
        super().__init__("live-media", timeout=12)
        self.health_lock = threading.Lock()
        self.health = {}
        self.pressure = {}
        self.publish = publish
        self.alerted = {}
        self.uplink_bps, self.stream_bps = 6_000_000, 2_000_000
        # Key by (camera, exchange). A None exchange denotes the shared WHIP publisher.
        self.publishers = {}
        self.rate_proposals = {}
        self.layers = {}
        self.encoding = {}

    def _share_rates(self):
        from fleetsentinel_ingest.live.codec import PreviewLayer

        if not self.publishers:
            self.layers.clear()
            return
        ceiling = min(self.stream_bps, self.uplink_bps // len(self.publishers))
        now = time.monotonic()
        rates = {}
        peaks = {}
        for key, track in self.publishers.items():
            track.max_bitrate = ceiling
            rate = min(ceiling, self.rate_proposals[key])
            history = self.pressure.get(key[1])
            # REMB may follow a quiet source, especially at startup. Only
            # constrain the rendition when this receiver also reported congestion.
            if (track.remb and now - track.remb[0] < 2 and track.last_congestion is not None
                    and now - track.last_congestion < 5 and not (history and history.probe)):
                rate = min(rate, track.remb[1])
            rates[key] = max(100_000, rate)
            if key[1]:
                peaks[key[0]] = max(peaks.get(key[0], 0), rates[key])

        # WHIP publishers share the same vehicle-to-relay bottleneck. A
        # browser-specific rate cut must never lower another camera's rate.
        relay_rate = min((r for (_, peer), r in rates.items() if not peer), default=ceiling)
        groups = {}
        for key, track in self.publishers.items():
            camera, peer = key
            if not peer:
                rates[key] = relay_rate
            # Keep a congested peer off a much faster peer's rendition even
            # when both could sustain 800 kbps. Require headroom to rejoin.
            was_low = track.layer and track.layer.low
            threshold = max(800_000, min(ceiling, 950_000)) if was_low else 800_000
            if peer and track.last_congestion is not None:
                threshold = max(threshold, peaks[camera] * (.85 if was_low else .75))
            low = rates[key] < threshold
            groups.setdefault((camera, low), []).append(key)

        active = {}
        for group, keys in groups.items():
            layer = self.layers.get(group) or PreviewLayer(self.encoder_backend, group[1])
            active[group] = layer
            target = min(rates[k] for k in keys)
            if layer.low:
                target = min(500_000, target)
            layer.target_bitrate = target
            for key in keys:
                self.publishers[key].select(layer)
        self.layers = active

    def _retire_publisher(self, key):
        camera, peer = key
        track = self.publishers.pop(key)
        self.rate_proposals.pop(key)
        relay = (camera, None)
        if peer and relay in self.publishers:
            # WHIP starts at the reduced overlap rate. Reuse the departing
            # peer's share without exceeding the previous aggregate target.
            current = self.publishers[relay].target_bitrate
            recovered = current + min(current, track.target_bitrate)
            self.rate_proposals[relay] = min(self.stream_bps, self.uplink_bps // len(self.publishers),
                                             max(self.rate_proposals[relay], recovered))
        self._share_rates()

    def offer(self, camera, capture_us, payload):
        self.mailbox.offer(camera, capture_us, payload)

    def end_source(self):
        self.mailbox.ended = True
        with self.store.atomic():
            self.store.set_meta("live_source_ended", "1")

    def status(self):
        with self.health_lock:
            now = time.monotonic()
            return dict(source_ended=self.mailbox.ended, source_clock=self.source_clock,
                        congested_peers=[peer_tag(peer) for peer, history in self.pressure.items()
                                         if history.level(now)],
                        cameras={k: dict(v) for k, v in self.health.items()})

    def _notify_congestion(self, desired, channels):
        now = time.monotonic()
        active = {}
        for channel in channels:
            if channel.get("media", True) or len(channel.get("peers", [])) < 2:
                continue
            histories = {p: self.pressure[p] for p in channel["peers"] if p in self.pressure}
            ready = {p: level for p, h in histories.items() if (level := h.ready(now))}
            if len(ready) >= 2:
                # Restore only peers of this camera, once, at most to their
                # pre-cut rates. Normal AIMD and the shared uplink cap stay active.
                for peer, severity in ready.items():
                    key = (channel["camera"], peer)
                    self.rate_proposals[key] = min(self.publishers[key].max_bitrate,
                                                   histories[peer].begin_probe(now, severity))
                self._share_rates()
            affected = {p: level for p, h in histories.items() if (level := h.level(now))}
            if len(affected) < 2:
                continue
            stream = channel["stream"]
            active[stream] = sorted(peer_tag(p) for p in affected)
            if self.alerted.get(stream) == active[stream]:
                continue
            # End the probe before WHIP joins the two existing publishers.
            for peer in affected:
                key = (channel["camera"], peer)
                self.rate_proposals[key] = min(self.rate_proposals[key], histories[peer].reduced_rate)
            self._share_rates()
            if not self.publish:
                continue
            severity = "severe" if list(affected.values()).count("severe") >= 2 else "normal"
            payload = canonical(dict(command_id=desired["command_id"], stream=stream,
                                     severity=severity, congested_peers=active[stream]))
            try:
                self.publish(f"fleet/v1/{self.store.vehicle_id}/live/congestion", payload)
            except ConnectionError:
                # The next live_sync receipt also carries current congestion.
                LOG.warning("Live congestion notification unavailable")
        self.alerted = active

    def _status(self, camera, **fields):
        with self.health_lock:
            self.health.setdefault(camera, {}).update(fields)

    def frame_is_stale(self, camera, capture_us):
        # Simulator timestamps preserve the MCAP timeline and save anchors.
        # Freshness there means a newly rendered frame, not epoch-wall proximity.
        if self.source_clock == "simulation":
            return self.mailbox.is_stale(camera, capture_us)
        return time.time_ns() // 1000 - capture_us > 1_000_000

    @staticmethod
    def _encode_preview(capture_us, payload, jobs):
        import av
        from PIL import Image
        from fleetsentinel_ingest.clips.camera import RawCameraFrame

        raw = isinstance(payload, RawCameraFrame)
        wall_us = payload.captured_wall_us if raw else None
        packets = []
        # One source decode for all active renditions, off the ICE event loop.
        with payload.image() if raw else Image.open(io.BytesIO(payload)) as image:
            for layer, target, force in jobs:
                preview = stamp_preview(image, capture_us, low_bandwidth=layer.low,
                                        captured_wall_us=wall_us)
                frame = av.VideoFrame.from_image(preview)
                frame.pts = (wall_us if raw else capture_us) * 90 // 1000
                frame.time_base = Fraction(1, 90_000)
                layer.encoder.target_bitrate = target
                packets.append(layer.encoder.encode_packet(frame, force))
        return packets

    async def _encode_camera(self, camera, capture_us, payload):
        jobs = []
        for key, layer in self.layers.items():
            if key[0] != camera or not layer.due(capture_us):
                continue
            jobs.append((layer, layer.target_bitrate, layer.keyframe))
            layer.keyframe = False
        if not jobs:
            return
        packets = await asyncio.to_thread(self._encode_preview, capture_us, payload, jobs)
        for (layer, _, _), packet in zip(jobs, packets):
            layer.capture_us = capture_us
            if packet.size:
                layer.packet = packet
                layer.sequence += 1
        self._status(camera, state="STREAMING", capture_us=capture_us)

    async def _produce(self, camera, capture_us, payload):
        try:
            await self._encode_camera(camera, capture_us, payload)
        finally:
            # A done callback runs one event-loop tick later. A late receiver
            # awaiting an already finished job would spin until that callback.
            self.encoding.pop(camera)

    async def _next_packet(self, track):
        from aiortc.mediastreams import MediaStreamError

        camera = track.camera
        while not self.stop_event.is_set() and track.readyState == "live":
            layer = track.layer
            if layer.sequence > track.sequence and layer.capture_us > track.last:
                # A late consumer skips old pictures and resumes on an IDR.
                if layer.packet.is_keyframe or (layer.sequence == track.sequence + 1 and not track.needs_key):
                    track.sequence = layer.sequence
                    track.last = layer.capture_us
                    track.needs_key = False
                    return layer.packet
                layer.keyframe = True
                track.needs_key = True

            task = self.encoding.get(camera)
            if task is None:
                sample = self.mailbox.latest(camera, max(layer.capture_us, track.last))
                if not sample:
                    await asyncio.sleep(.005)
                    continue
                capture_us, payload = sample
                if self.frame_is_stale(camera, capture_us):
                    self._status(camera, state="STALE_SOURCE")
                    track.last = capture_us
                    continue
                if not layer.due(capture_us):
                    await asyncio.sleep(.005)
                    continue
                task = asyncio.create_task(self._produce(camera, capture_us, payload))
                self.encoding[camera] = task
            # Losing one viewer must not cancel another viewer's encode.
            await asyncio.shield(task)
        raise MediaStreamError

    async def _publish(self, camera, stream, publish_token, peer=None):
        import aiohttp
        from aiortc import RTCConfiguration, RTCIceServer, RTCPeerConnection, RTCSessionDescription, RTCRtpSender
        from fleetsentinel_ingest.live.codec import PreviewTrack, install_packetizer

        key = (camera, peer)
        servers = self.ice_servers
        if peer:
            if not self.signaling_url:
                raise ValueError("peer route requires a configured signaling endpoint")
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as http:
                offer = await fetch_offer(http, self.signaling_url, peer)
            servers = offer["ice_servers"]
        pc = RTCPeerConnection(RTCConfiguration(iceServers=[RTCIceServer(**s) for s in servers]))
        ceiling = min(self.stream_bps, self.uplink_bps // (len(self.publishers) + 1))
        track = PreviewTrack(self, camera, ceiling)
        sender = pc.addTrack(track)
        install_packetizer(sender, track)
        initial_rate = track.target_bitrate
        if peer and (camera, False) in self.layers:
            initial_rate = min(ceiling, self.layers[camera, False].target_bitrate)
        elif not peer:
            initial_rate = min((t.target_bitrate for (c, _), t in self.publishers.items()
                                if c == camera), default=initial_rate)
        self.publishers[key] = track
        self.rate_proposals[key] = initial_rate
        self._share_rates()
        codecs = [c for c in RTCRtpSender.getCapabilities("video").codecs if c.mimeType == "video/H264"]
        pc.getTransceivers()[0].setCodecPreferences(codecs)
        resource = None
        self._status(camera, state="CONNECTING", stream=stream)
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as http:
                if peer:
                    await pc.setRemoteDescription(RTCSessionDescription(offer["sdp"], "offer"))
                    await pc.setLocalDescription(await pc.createAnswer())
                    async with http.post(self.signaling_url + "/answers", data=pc.localDescription.sdp,
                            headers={"Content-Type": "application/sdp", "Authorization": "Bearer " + peer},
                            allow_redirects=False) as response:
                        if response.status != 200:
                            raise ConnectionError("peer negotiation expired")
                else:
                    await pc.setLocalDescription(await pc.createOffer())
                    endpoint = self.media_url + "/" + stream + "/whip"
                    async with http.post(endpoint, data=pc.localDescription.sdp,
                                         headers={"Content-Type": "application/sdp",
                                                  "Authorization": "Bearer " + publish_token}) as response:
                        if response.status != 201:
                            raise ConnectionError(f"WHIP HTTP {response.status}")
                        resource = urljoin(endpoint, response.headers["Location"])
                        # Never follow a relay-provided location to another origin.
                        if urlsplit(resource).netloc != urlsplit(endpoint).netloc:
                            raise ValueError("WHIP resource changed origin")
                        await pc.setRemoteDescription(RTCSessionDescription(await response.text(), "answer"))
                next_stats = 0
                previous_packets = previous_nacks = 0
                rate = UplinkRate(time.monotonic())
                if peer:
                    with self.health_lock:
                        self.pressure[peer] = PeerPressure()
                while not self.stop_event.is_set() and pc.connectionState not in ("failed", "closed"):
                    if time.monotonic() >= next_stats:
                        stats = await sender.getStats()
                        feedback = {}
                        for item in stats.values():
                            if item.type == "remote-inbound-rtp":
                                feedback.update(report=item.timestamp, loss=item.fractionLost / 256, rtt=item.roundTripTime,
                                                packets_lost=item.packetsLost, packets_received=item.packetsReceived)
                                self._status(camera, rtcp_fraction_lost=item.fractionLost / 256,
                                             rtcp_rtt_ms=None if item.roundTripTime is None else item.roundTripTime * 1000)
                            elif item.type == "outbound-rtp":
                                self._status(camera, outbound_bytes=item.bytesSent)
                                feedback["nack_loss"] = min(1, (track.recovery.nacked - previous_nacks)
                                                            / max(1, item.packetsSent - previous_packets))
                                previous_packets, previous_nacks = item.packetsSent, track.recovery.nacked
                        now = time.monotonic()
                        previous = self.rate_proposals[key]
                        self.rate_proposals[key] = rate.update(now, previous, track.max_bitrate, **feedback)
                        if rate.congested:
                            track.last_congestion = now
                        if peer:
                            with self.health_lock:
                                self.pressure[peer].observe(now, rate, previous, self.rate_proposals[key], track.max_bitrate)
                        self._share_rates()
                        self._status(camera, encoder_bitrate_bps=track.target_bitrate, rate_reason=rate.reason,
                                     encode_calls=track.layer.encoder.encode_calls,
                                     encode_seconds=track.layer.encoder.encode_seconds,
                                     retransmitted_packets=track.recovery.sent,
                                     skipped_retransmissions=track.recovery.skipped,
                                     nacked_packets=track.recovery.nacked)
                        next_stats = time.monotonic() + 1
                    await asyncio.sleep(.1)
        finally:
            with self.health_lock:
                self.pressure.pop(peer, None)
            self._retire_publisher(key)
            track.stop()
            await pc.close()
            if resource:
                try:
                    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=2)) as http:
                        async with http.delete(resource):
                            pass
                except Exception:
                    pass  # ICE/lease expiry is the second cleanup boundary.

    async def _run(self):
        tasks = {}
        retries = {}
        try:
            while not self.stop_event.is_set():
                desired = json.loads(self.store.get_meta("live_desired") or "{}")
                active = desired.get("channels", []) if desired.get("expires_at_ms", 0) > time.time_ns() // 1_000_000 else []
                if self.mailbox.ended:
                    active = []
                self.uplink_bps = desired.get("uplink_bps", 6_000_000)
                self.stream_bps = desired.get("stream_bps", 2_000_000)
                self._notify_congestion(desired, active)
                wanted = {}
                for channel in active:
                    camera = channel["camera"]
                    target = (channel["stream"], channel["publish_token"])
                    if channel.get("media", True):
                        wanted[camera, None] = target
                    for peer in channel.get("peers", []):
                        wanted[camera, peer] = target
                if self.transport is not None:
                    self.transport.set_live_priority(bool(wanted))
                for key, (target, task) in list(tasks.items()):
                    camera, peer = key
                    if wanted.get(key) != target or task.done():
                        task.cancel()
                        result, = await asyncio.gather(task, return_exceptions=True)
                        if isinstance(result, Exception):
                            LOG.warning("Live publisher %s stopped (%s)", camera, type(result).__name__)
                        if key in wanted:
                            # Only WHIP can reconnect autonomously. A fresh browser
                            # negotiation supplies new ICE credentials and a new key.
                            retries[key] = float("inf") if peer else time.monotonic() + .5
                        if not any(k[0] == camera for k in wanted):
                            self._status(camera, state="SOURCE_ENDED" if self.mailbox.ended else "STOPPED")
                        del tasks[key]
                for key in retries.keys() - wanted.keys():
                    del retries[key]
                for key, target in wanted.items():
                    if key not in tasks and time.monotonic() >= retries.get(key, 0):
                        camera, peer = key
                        tasks[key] = (target, asyncio.create_task(self._publish(camera, *target, peer)))
                await asyncio.sleep(.05)
        finally:
            for _, task in tasks.values():
                task.cancel()
            await asyncio.gather(*(t for _, t in tasks.values()), return_exceptions=True)
            await asyncio.gather(*self.encoding.values(), return_exceptions=True)
            if self.transport is not None:
                self.transport.set_live_priority(False)

    def start(self):
        # Load codec/crypto modules when the service starts, not on an operator's
        # first click. No camera is decoded, encoded or transmitted here.
        import aiortc  # noqa: F401
        import av  # noqa: F401
        with self.store.atomic():
            self.store.set_meta("live_source_ended", "0")
        super().start()

    def _work(self):
        asyncio.run(self._run())
