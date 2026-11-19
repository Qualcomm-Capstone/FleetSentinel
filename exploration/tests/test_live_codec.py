from fractions import Fraction

import av
from PIL import Image
from aiortc.codecs.h264 import H264PayloadDescriptor

from fleetsentinel_ingest.live_codec import LiveH264Encoder
from fleetsentinel_ingest.live_media import stamp_preview, read_stamp


def test_actual_h264_has_bounded_keyframes_and_preserves_capture_timestamp():
    encoder = LiveH264Encoder()
    decoder = av.CodecContext.create("h264", "r")
    keys = []
    received = []
    for index in range(18):
        capture = 1_794_234_567_000_000 + index * 83_334
        frame = av.VideoFrame.from_image(stamp_preview(Image.new("RGB", (1600, 900), "blue"), capture))
        frame.pts, frame.time_base = index * 7500, Fraction(1, 90_000)
        payloads, timestamp = encoder.encode(frame)
        data = b"".join(H264PayloadDescriptor.parse(p)[1] for p in payloads)
        for decoded in decoder.decode(av.Packet(data)):
            received.append(read_stamp(decoded.to_image()))
            if decoded.key_frame:
                keys.append(index)
    assert keys == [0, 6, 12]
    assert received == [1_794_234_567_000_000 + i * 83_334 for i in range(18)]


def test_bitrate_feedback_respects_current_shared_ceiling():
    encoder = LiveH264Encoder(max_bitrate=1_000_000)
    encoder.target_bitrate = 9_000_000
    assert encoder.target_bitrate == 1_000_000
    encoder.target_bitrate = 250_000
    assert encoder.target_bitrate == 250_000


def test_recovery_does_not_repeat_or_drain_old_frames_including_timestamp_wrap():
    from aiortc.rtp import RtpPacket
    from fleetsentinel_ingest.live_codec import LiveRecoveryBudget
    now = [0.0]
    budget = LiveRecoveryBudget(lambda: now[0])
    packet = RtpPacket(sequence_number=1, timestamp=0xfffffff0)
    packet.payload = b'x' * 1000
    assert budget.allow(packet, 9000, 300_000)
    now[0] += 1
    assert not budget.allow(packet, 9000, 300_000), 'same packet must not be repeatedly retried'
    packet.sequence_number = 2
    assert not budget.allow(packet, 30_000, 300_000), 'recovery must not send stale video'


def test_recovery_burst_is_bounded_even_when_many_distinct_packets_are_nacked():
    from aiortc.rtp import RtpPacket
    from fleetsentinel_ingest.live_codec import LiveRecoveryBudget
    now = [0.0]
    budget = LiveRecoveryBudget(lambda: now[0])
    def attempt(seq):
        packet = RtpPacket(sequence_number=seq, timestamp=9000)
        packet.payload = b'x' * 1000
        return budget.allow(packet, 9000, 300_000)
    assert sum(attempt(i) for i in range(100)) == 2
    now[0] = .2
    assert attempt(100)
    assert not attempt(101)
