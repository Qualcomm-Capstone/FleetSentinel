"""Pinned aiortc encoder adapter: bounded GOP and per-camera bitrate ceilings.

aiortc 1.14 has no public per-sender encoder factory. Keep its private assignment
in this single version-checked adapter and test the encoded bitstream on upgrades.
RTCP PLI/REMB still reach this encoder through the normal RTCRtpSender path.
"""
import av
from fractions import Fraction
import aiortc
import time
from aiortc.codecs.h264 import H264Encoder
from aiortc.rtp import RTP_HISTORY_SIZE


class LiveRecoveryBudget:
    """Bound NACK recovery so old packets cannot crowd out the next keyframe.

    A packet gets one retry within 300 ms of the newest sent video timestamp.
    Recovery has a separate 20% bitrate allowance and at most two packets of
    burst credit. Dropped preview recovery never deletes the durable original.
    """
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
        self.credit = min(2400, self.credit + (now - self.updated) * bitrate / 40)
        self.updated = now
        key = (packet.sequence_number, packet.timestamp)
        if key not in self.requested:
            self.requested[key] = None
            self.nacked += 1
            if len(self.requested) > RTP_HISTORY_SIZE:
                del self.requested[next(iter(self.requested))]
        age = (newest_timestamp - packet.timestamp) & 0xffffffff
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
        seconds = float(frame.pts * frame.time_base)
        force_keyframe = force_keyframe or self.last_key_pts is None or seconds - self.last_key_pts >= .5
        if force_keyframe:
            self.last_key_pts = seconds
        started = time.perf_counter()
        try:
            return super().encode(frame, force_keyframe)
        finally:
            self.encode_calls += 1
            self.encode_seconds += time.perf_counter() - started


class VideoToolboxH264Encoder(LiveH264Encoder):
    """Vehicle adapter: require hardware, synchronous low delay, no B frames.

    aiortc assigns the input timestamp to returned payloads. Therefore delayed
    or reordered packets must fail instead of silently receiving a wrong RTP PTS.
    """
    def _encode_frame(self, frame, force_keyframe):
        if self.codec and (self.codec.width != frame.width or self.codec.height != frame.height
                           or abs(self.target_bitrate - self.codec.bit_rate) / self.codec.bit_rate > .1):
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


def install_encoder(sender, max_bitrate, *, backend="software"):
    if aiortc.__version__ != "1.14.0" or not hasattr(sender, "_RTCRtpSender__encoder"):
        raise RuntimeError("live codec adapter requires validated aiortc 1.14.0")
    if backend not in ("software", "videotoolbox"):
        raise ValueError("unknown vehicle encoder backend")
    encoder = (VideoToolboxH264Encoder if backend == "videotoolbox" else LiveH264Encoder)(max_bitrate)
    sender._RTCRtpSender__encoder = encoder
    recovery = LiveRecoveryBudget()
    retransmit = sender._retransmit

    async def bounded_retransmit(sequence_number):
        packet = sender._RTCRtpSender__rtp_history.get(sequence_number % RTP_HISTORY_SIZE)
        if packet and packet.sequence_number == sequence_number and recovery.allow(
            packet, sender._RTCRtpSender__rtp_timestamp, encoder.target_bitrate
        ):
            await retransmit(sequence_number)

    sender._retransmit = bounded_retransmit
    encoder.recovery = recovery
    return encoder
