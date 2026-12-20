"""aiortc 1.14의 비공개 송신기 API에 의존하므로 버전 변경 시 인코딩 경로를 확인한다."""

import time
from fractions import Fraction

import aiortc
import av
from aiortc.codecs.h264 import H264Encoder
from aiortc.rtp import RTP_HISTORY_SIZE


class LiveRecoveryBudget:
    """오래된 패킷 재전송이 다음 키프레임을 밀어내지 않도록 재전송량을 제한한다."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.updated = clock()
        self.credit = 2400
        self.retried = {}
        self.requested = {}
        self.nacked = 0
        self.sent = self.skipped = 0

    def allow(self, packet, newest_timestamp, bitrate):
        now = self.clock()
        # 송신률의 20%를 재전송에 배정한다. 비트를 바이트로 바꾸면 초당 예산은 bitrate × 0.2 ÷ 8이다.
        self.credit = min(2400, self.credit + (now - self.updated) * bitrate / 40)
        self.updated = now
        key = (packet.sequence_number, packet.timestamp)
        if key not in self.requested:
            self.requested[key] = None
            self.nacked += 1
            if len(self.requested) > RTP_HISTORY_SIZE:
                del self.requested[next(iter(self.requested))]
        # RTP 시각이 32비트 경계를 넘어도 경과 시간을 구한다. 90 kHz 기준으로 27,000틱은 300ms다.
        age = (newest_timestamp - packet.timestamp) & 0xFFFFFFFF
        cost = len(packet.payload) + 80
        if age > 27_000 or key in self.retried or cost > self.credit:
            self.skipped += 1
            return False
        self.credit -= cost
        self.retried[key] = None
        if len(self.retried) > RTP_HISTORY_SIZE:
            del self.retried[next(iter(self.retried))]
        self.sent += 1
        return True


class LiveH264Encoder(H264Encoder):
    def __init__(self, max_bitrate=2_000_000):
        super().__init__()
        self.max_bitrate = max_bitrate
        self._bitrate = min(1_000_000, max_bitrate)
        self.last_key_pts = None
        self.encode_calls = 0
        self.encode_seconds = 0.0

    @property
    def target_bitrate(self):
        return self._bitrate

    @target_bitrate.setter
    def target_bitrate(self, value):
        self._bitrate = max(100_000, min(self.max_bitrate, int(value)))

    def encode(self, frame, force_keyframe=False):
        return self.pack(self.encode_packet(frame, force_keyframe))

    def encode_packet(self, frame, force_keyframe=False):
        seconds = float(frame.pts * frame.time_base)
        force_keyframe = force_keyframe or self.last_key_pts is None or seconds - self.last_key_pts >= 0.5
        if force_keyframe:
            self.last_key_pts = seconds
        started = time.perf_counter()
        try:
            units = list(self._encode_frame(frame, force_keyframe))
            packet = av.Packet(b"".join(b"\x00\x00\x00\x01" + unit for unit in units))
            packet.pts, packet.time_base = frame.pts, frame.time_base
            packet.is_keyframe = any(unit and unit[0] & 31 == 5 for unit in units)
            return packet
        finally:
            self.encode_calls += 1
            self.encode_seconds += time.perf_counter() - started


class VideoToolboxH264Encoder(LiveH264Encoder):
    def _encode_frame(self, frame, force_keyframe):
        if self.codec and (
            self.codec.width != frame.width
            or self.codec.height != frame.height
            or abs(self.target_bitrate - self.codec.bit_rate) / self.codec.bit_rate > 0.1
        ):
            self.codec = None
        if self.codec is None:
            codec = av.CodecContext.create("h264_videotoolbox", "w")
            codec.width, codec.height = frame.width, frame.height
            codec.pix_fmt = "nv12"
            codec.time_base = Fraction(1, 90000)
            codec.framerate = Fraction(30, 1)
            codec.bit_rate = self.target_bitrate
            codec.max_b_frames = 0
            codec.gop_size = 15
            codec.flags |= av.codec.context.Flags.low_delay
            codec.options = {"allow_sw": "0", "realtime": "1", "profile": "baseline"}
            codec.open()
            if codec.options:
                raise RuntimeError(f"unrecognized hardware encoder options: {codec.options}")
            self.codec = codec
            force_keyframe = True
        frame.pict_type = av.video.frame.PictureType.I if force_keyframe else av.video.frame.PictureType.NONE
        packets = self.codec.encode(frame)
        expected = int(frame.pts * frame.time_base * 90000)
        if not packets or any(p.pts != expected or p.dts != expected for p in packets):
            raise RuntimeError("hardware encoder buffered/reordered a live frame")
        yield from self._split_bitstream(b"".join(bytes(p) for p in packets))


class PreviewLayer:
    """같은 카메라와 화질을 선택한 시청자들이 인코더와 최신 H.264 패킷을 공유한다."""

    def __init__(self, backend, low):
        if backend not in ("software", "videotoolbox"):
            raise ValueError("unknown vehicle encoder backend")
        self.encoder = (VideoToolboxH264Encoder if backend == "videotoolbox" else LiveH264Encoder)()
        self.low = low
        self.target_bitrate = None
        self.capture_us = -1
        self.packet = None
        self.sequence = 0
        self.keyframe = True

    def due(self, capture_us):
        if self.capture_us < 0:
            return True
        # 400 kbps 미만에서는 프레임당 쓸 수 있는 데이터를 늘리기 위해 초당 약 6장으로 제한한다.
        interval = 166_666 if self.target_bitrate < 400_000 else 1
        return capture_us - self.capture_us >= interval


class PreviewTrack(aiortc.VideoStreamTrack):
    def __init__(self, edge, camera, ceiling):
        super().__init__()
        self.edge, self.camera = edge, camera
        self.max_bitrate = ceiling
        self.target_bitrate = min(ceiling, 1_000_000)
        self.layer = None
        self.needs_key = True
        self.last = -1
        self.sequence = 0
        self.recovery = LiveRecoveryBudget()
        self.remb = None
        self.last_congestion = None

    def select(self, layer):
        self.target_bitrate = layer.target_bitrate
        # 화질을 바꾸면 이전 인코더의 참조 프레임을 쓸 수 없어 새 키프레임부터 전달한다.
        if self.layer is not layer:
            self.layer = layer
            self.needs_key = True
            self.sequence = layer.sequence
            layer.keyframe = True

    async def recv(self):
        return await self.edge._next_packet(self)


class PeerPacketizer(H264Encoder):
    """미리 인코딩한 패킷은 aiortc의 프레임 처리 경로를 거치지 않아 PLI를 별도로 처리한다."""

    def __init__(self, track):
        super().__init__()
        self.track = track

    @property
    def target_bitrate(self):
        return self.track.target_bitrate

    @target_bitrate.setter
    def target_bitrate(self, value):
        self.track.remb = (time.monotonic(), int(value))


def install_packetizer(sender, track):
    if aiortc.__version__ != "1.14.0" or not hasattr(sender, "_RTCRtpSender__encoder"):
        raise RuntimeError("live codec adapter requires validated aiortc 1.14.0")
    sender._RTCRtpSender__encoder = PeerPacketizer(track)

    def request_keyframe():
        if track.layer:
            track.layer.keyframe = True

    sender._send_keyframe = request_keyframe
    recovery = track.recovery
    retransmit = sender._retransmit

    async def bounded_retransmit(sequence_number):
        packet = sender._RTCRtpSender__rtp_history.get(sequence_number % RTP_HISTORY_SIZE)
        if (
            packet
            and packet.sequence_number == sequence_number
            and recovery.allow(packet, sender._RTCRtpSender__rtp_timestamp, track.target_bitrate)
        ):
            await retransmit(sequence_number)

    sender._retransmit = bounded_retransmit
