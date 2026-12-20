"""Conservative publisher rate fallback for relays without REMB feedback.

Consume fresh RTCP receiver reports exposed by aiortc. This is bounded
loss/delay-based AIMD, not a claim of implementing Google's TWCC controller.
No original bytes, upload rates or operator camera priorities are changed.
"""
from collections import deque
import math


class PeerPressure:
    """Verify persistent congestion using the existing video, without padding."""

    def __init__(self):
        self.cuts = deque(maxlen=8)
        self.last_feedback = None
        self.before_cut = 0
        self.reduced_rate = 0
        self.ratio = 1
        self.rtt = None
        self.probe = None
        self.confirmed = None
        self.cooldown = 0

    def observe(self, now, rate, previous, proposal, ceiling):
        if (rate.reason == "feedback_missing" or
                (self.last_feedback is not None and now - self.last_feedback > 3)):
            self.cuts.clear()
            self.probe = self.confirmed = None
        if not rate.feedback_received:
            return
        self.last_feedback = now
        self.rtt = rate.rtt
        self.ratio = proposal / ceiling
        if self.probe:
            started, severity, baseline = self.probe
            if rate.rtt is not None and (baseline is None or rate.rtt < baseline):
                baseline = rate.rtt
                self.probe = (started, severity, baseline)
            # Ignore queued feedback from before the probe and decaying RTT.
            if now - started > 3:
                self.probe = None
            elif now - started >= .5 and rate.congested and (
                    rate.reason == "packet_loss" or
                    (rate.rtt is not None and baseline is not None and rate.rtt > baseline + .04)):
                self.confirmed = (now, severity)
                self.probe = None
            return
        if now < self.cooldown:
            return
        self.reduced_rate = proposal
        if self.ratio >= .7:
            self.cuts.clear()
        elif rate.congested:
            if not self.cuts or now - self.cuts[-1][0] > 5:
                self.cuts.clear()
                self.before_cut = previous
            self.cuts.append((now, rate.severe))

    def ready(self, now):
        if (len(self.cuts) < 2 or now - self.last_feedback > 2
                or now - self.cuts[-1][0] > 5):
            return None
        if self.ratio < .4 and any(severe and now - ts >= 2 for ts, severe in self.cuts):
            return "severe"
        if now - self.cuts[0][0] >= 5:
            return "normal"
        return None

    def begin_probe(self, now, severity):
        self.probe = (now, severity, self.rtt)
        self.cooldown = now + 8
        self.cuts.clear()
        return self.before_cut

    def level(self, now):
        if self.confirmed and now - self.confirmed[0] <= 5 and now - self.last_feedback <= 2:
            return self.confirmed[1]
        return None


class UplinkRate:
    def __init__(self, now):
        self.last_feedback = now
        self.last_cut = now - 5
        self.last_report = None
        self.packet_counts = None
        self.baseline_rtt = None
        self.clean = 0
        self.rtt = None
        self.reason = "awaiting_feedback"
        self.feedback_received = self.congested = self.severe = False

    def update(self, now, bitrate, ceiling, *, report=None, loss=None, rtt=None, nack_loss=0,
               packets_lost=None, packets_received=None):
        target = max(100_000, min(ceiling, bitrate))
        fresh = report is not None and report != self.last_report
        valid_report = fresh and loss is not None and math.isfinite(loss) and 0 <= loss <= 1
        self.feedback_received = valid_report or nack_loss >= .03
        self.congested = self.severe = False
        if self.feedback_received:
            if valid_report:
                self.last_report = report
                # fractionLost describes only the last RTCP report. Several
                # reports can arrive between our one-second samples.
                if packets_lost is not None and packets_received is not None:
                    total = packets_received + packets_lost
                    if self.packet_counts:
                        previous_total, previous_lost = self.packet_counts
                        sent = total - previous_total
                        missed = packets_lost - previous_lost
                        if 0 < missed <= sent:
                            loss = max(loss, missed / sent)
                    self.packet_counts = total, packets_lost
            loss = max(loss if valid_report else 0, nack_loss)
            self.last_feedback = now
            if rtt is not None and math.isfinite(rtt) and rtt >= 0:
                self.baseline_rtt = rtt if self.baseline_rtt is None else min(self.baseline_rtt, rtt)
            else:
                rtt = None
            self.rtt = rtt
            delayed = rtt is not None and rtt > max(.2, self.baseline_rtt + .12)
            if loss >= .03 or delayed:
                self.congested = True
                self.severe = loss >= .15 or (delayed and rtt >= .5)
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
