from fleetsentinel_ingest.live_rate import UplinkRate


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


def test_shared_encoder_cut_does_not_count_as_a_second_congested_peer():
    from fleetsentinel_ingest.live_rate import PeerPressure

    def measure(losses, *, missing=(), restored=False):
        history, rate = PeerPressure(), UplinkRate(0)
        target = 1_000_000
        for t in range(1, 13):
            feedback = {} if t in missing else {"report": t, "loss": .18 if t in losses else 0, "rtt": .01}
            target = rate.update(t, target, 2_000_000, **feedback)
            if restored and t == 9:
                target = 1_600_000
            history.observe(t, rate, target, 2_000_000)
            if t <= 10:
                assert not history.sustained(t)
        return history

    # Low initial quality and the other peer's encoder cap are not loss signals.
    assert not measure([]).sustained(12)
    assert not measure([1]).sustained(12)
    assert not measure([1, 2], restored=True).sustained(12)
    assert not measure([1, 2], missing=(6, 7, 8, 9)).sustained(12)
    constrained = measure([1, 2])
    assert constrained.sustained(12)
    assert not constrained.sustained(15)
