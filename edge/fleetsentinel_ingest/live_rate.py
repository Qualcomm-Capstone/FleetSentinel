"""Conservative publisher rate fallback for relays without REMB feedback.

Consume fresh RTCP receiver reports exposed by aiortc. This is bounded
loss/delay-based AIMD, not a claim of implementing Google's TWCC controller.
No original bytes, upload rates or operator camera priorities are changed.
"""
from collections import deque
import math


class PeerPressure:
    """Two consecutive five-second windows of *this peer's* RTCP feedback."""

    def __init__(self):
        self.samples = deque(maxlen=18)
        self.low_since = None

    def observe(self, now, rate, proposal, ceiling):
        # Encoder targets are shared. Only count a peer's own independent cuts.
        if (proposal >= .7 * ceiling or rate.reason == "feedback_missing"
                or (self.samples and now - self.samples[-1][0] > 3)):
            self.low_since = None
            self.samples.clear()
        if not rate.feedback_received or proposal >= .7 * ceiling:
            return
        if self.low_since is None:
            if not rate.congested:
                return
            self.low_since = now
        self.samples.append((now, rate.congested))

    def sustained(self, now):
        if self.low_since is None or now - self.low_since < 10 or now - self.samples[-1][0] > 2:
            return False
        # AIMD may suppress further loss by sacrificing quality. Require multiple
        # cuts and fresh feedback in both windows, not continued packet loss.
        cuts = sum(bad for ts, bad in self.samples if now - ts <= 16)
        return cuts >= 2 and all(
            sum(start < ts <= start + 5 for ts, _ in self.samples) >= 3
            for start in (now - 10, now - 5)
        )


class UplinkRate:
    def __init__(self, now):
        self.last_feedback = now
        self.last_cut = now - 5
        self.last_report = None
        self.baseline_rtt = None
        self.clean = 0
        self.reason = "awaiting_feedback"
        self.feedback_received = self.congested = False

    def update(self, now, bitrate, ceiling, *, report=None, loss=None, rtt=None, nack_loss=0):
        target = max(100_000, min(ceiling, bitrate))
        fresh = report is not None and report != self.last_report
        valid_report = fresh and loss is not None and math.isfinite(loss) and 0 <= loss <= 1
        self.feedback_received = valid_report or nack_loss >= .03
        self.congested = False
        if self.feedback_received:
            if valid_report:
                self.last_report = report
            loss = max(loss if valid_report else 0, nack_loss)
            self.last_feedback = now
            if rtt is not None and math.isfinite(rtt) and rtt >= 0:
                self.baseline_rtt = rtt if self.baseline_rtt is None else min(self.baseline_rtt, rtt)
            else:
                rtt = None
            delayed = rtt is not None and rtt > max(.2, self.baseline_rtt + .12)
            if loss >= .03 or delayed:
                self.congested = True
                target = target * (5 if loss >= .15 else 7) // 10
                self.reason = "packet_loss" if loss >= .03 else "queue_delay"
                self.last_cut, self.clean = now, 0
            elif loss < .01:
                self.clean += 1
                self.reason = "stable"
                if self.clean >= 3 and now - self.last_cut >= 5:
                    target += max(25_000, target // 10)
                    self.clean = 0
                    self.reason = "capacity_probe"
            else:
                self.clean = 0
                self.reason = "hold"
        elif now - self.last_feedback >= 3 and now - self.last_cut >= 1:
            target = target * 7 // 10
            self.last_cut, self.clean = now, 0
            self.reason = "feedback_missing"
        return max(100_000, min(ceiling, target))
