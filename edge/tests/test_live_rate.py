from fleetsentinel_ingest.live_rate import PeerPressure, UplinkRate


def test_high_loss_reduces_rate_even_without_remb_and_duplicate_stats_do_not_cut_twice():
    rate = UplinkRate(0)
    target = rate.update(1, 1_000_000, 2_000_000, report=1, loss=.7, rtt=.01)
    assert target == 500_000
    assert rate.update(1.5, target, 2_000_000, report=1, loss=.7, rtt=.01) == target
    assert rate.update(2, target, 2_000_000, report=2, loss=.3, rtt=.01) == 250_000
    assert rate.reason == "packet_loss"


def test_queue_growth_reduces_rate_before_drops_and_recovery_probes_slowly():
    rate = UplinkRate(0)
    rate.update(1, 1_000_000, 2_000_000, report=1, loss=0, rtt=.02)
    target = rate.update(2, 1_000_000, 2_000_000, report=2, loss=0, rtt=.25)
    assert target == 700_000 and rate.reason == "queue_delay"
    for now in (3, 4, 5, 6):
        assert rate.update(now, target, 2_000_000, report=now, loss=0, rtt=.03) == target
    assert rate.update(7, target, 2_000_000, report=7, loss=0, rtt=.03) == 770_000


def test_missing_feedback_does_not_increase_rate_and_channel_ceiling_is_respected():
    rate = UplinkRate(0)
    assert rate.update(2, 1_000_000, 2_000_000) == 1_000_000
    assert rate.update(3, 1_000_000, 2_000_000) == 700_000
    assert rate.update(3.5, 700_000, 2_000_000) == 700_000
    assert rate.update(4, 700_000, 2_000_000) == 490_000
    assert rate.update(5, 100_000, 2_000_000) == 100_000
    assert rate.update(6, 2_000_000, 300_000, report=6, loss=0, rtt=.01) == 300_000


def test_unique_nacks_reduce_rate_before_delayed_receiver_loss_report():
    rate = UplinkRate(0)
    target = rate.update(1, 1_000_000, 2_000_000, report=1, loss=0, rtt=.01)
    target = rate.update(2, target, 2_000_000, report=1, loss=0, nack_loss=.3)
    assert target == 500_000
    # A stale loss-free report cannot undo the immediate congestion signal.
    assert rate.update(3, target, 2_000_000, report=1, loss=0) == target


def test_cumulative_loss_between_samples_is_counted_once_and_ignores_counter_reset():
    rate = UplinkRate(0)
    def report(t, received, lost):
        return rate.update(t, 1_000_000, 2_000_000, report=t, loss=0,
                           packets_received=received, packets_lost=lost)
    assert report(1, 100, 0) == 1_000_000
    assert report(2, 180, 20) == 500_000
    assert report(3, 280, 20) == 1_000_000
    assert report(4, 10, 0) == 1_000_000


def pressure(losses, *, missing=(), restored=False):
    history, rate = PeerPressure(), UplinkRate(0)
    target = 1_000_000
    for t, loss in enumerate(losses, 1):
        feedback = {} if t in missing else {"report": t, "loss": loss, "rtt": .01}
        previous = target
        target = rate.update(t, target, 2_000_000, **feedback)
        if restored and t == 3:
            target = 1_600_000
        history.observe(t, rate, previous, target, 2_000_000)
    return history


def test_severe_and_normal_congestion_have_distinct_deadlines():
    severe = pressure([.2] * 3)
    assert severe.ready(3) == "severe"
    normal = pressure([.04] * 5)
    assert normal.ready(5) is None
    assert normal.ready(6) == "normal"
    assert normal.ready(8) is None
    assert pressure([.2, .2]).ready(2) is None


def test_low_startup_rate_missing_feedback_and_recovery_do_not_switch():
    assert not pressure([0] * 12).ready(12)
    assert not pressure([.2, .2, .2, 0], restored=True).ready(4)
    assert not pressure([.2] * 5, missing=(2, 3, 4)).ready(5)
    history = pressure([.2, .2, 0])
    assert history.level(3) is None
    history.begin_probe(3, "severe")
    rate = UplinkRate(3)
    for t in range(4, 9):
        rate.update(t, 1_000_000, 2_000_000, report=t, loss=0, rtt=.01)
        history.observe(t, rate, 1_000_000, 1_000_000, 2_000_000)
        assert history.level(t) is None
        assert history.ready(t) is None


def test_probe_needs_new_feedback_and_expires():
    history = pressure([.2, .2, .2])
    assert history.begin_probe(3, "severe") == 1_000_000
    rate = UplinkRate(3)
    for t in (3.1, 4):
        proposal = rate.update(t, 1_000_000, 2_000_000, report=t, loss=.2, rtt=.02)
        history.observe(t, rate, 1_000_000, proposal, 2_000_000)
        assert history.level(t) == (None if t < 4 else "severe")
    assert history.level(7) is None


def test_probe_detects_queue_rebuilding_below_the_original_rtt_peak():
    history = pressure([.2] * 3)
    history.rtt = .46
    history.begin_probe(3, "severe")
    rate = UplinkRate(3)
    for t, rtt in [(3.1, .01), (4, .26)]:
        proposal = rate.update(t, 1_000_000, 2_000_000, report=t, loss=0, rtt=rtt)
        history.observe(t, rate, 1_000_000, proposal, 2_000_000)
    assert history.level(4) == "severe"
