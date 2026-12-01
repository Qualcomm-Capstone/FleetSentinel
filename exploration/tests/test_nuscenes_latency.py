"""Request latency ends only when every requested object's reference is readable."""
import pytest

from tests.nuscenes_latency_support import latency_summary


def test_latency_is_cumulative_from_request_and_waits_for_last_object():
    start = 1_000_000
    jobs = [dict(id='a', actual_size_bytes=100, created_us=start + 100_000,
                 verified_us=start + 1_300_000, published_us=start + 1_500_000),
            dict(id='b', actual_size_bytes=200, created_us=start + 200_000,
                 verified_us=start + 2_500_000, published_us=start + 2_800_000)]
    parts = [dict(operation='PUT part', job_id='a', started_us=start + 200_000,
                  finished_us=start + 1_200_000),
             dict(operation='PUT part', job_id='b', started_us=start + 1_300_000,
                  finished_us=start + 2_300_000)]
    visible = {'a': dict(catalog_seen_us=start + 1_600_000, object_readable_us=start + 1_700_000),
               'b': dict(catalog_seen_us=start + 3_000_000, object_readable_us=start + 3_010_000)}
    result = latency_summary(start, start + 20_000, jobs, parts, visible)
    assert result['operator_accept_reply_s'] == .02
    assert result['first_object_readable_s'] == 1.7
    assert result['all_puts_finished_s'] == 2.3
    assert result['all_objects_verified_s'] == 2.5
    assert result['all_references_kafka_acked_s'] == 2.8
    assert result['all_references_queryable_s'] == 3
    assert result['all_objects_readable_s'] == 3.01
    assert result['bytes'] == 300
    with pytest.raises(AssertionError):
        latency_summary(start, start + 20_000, jobs, parts, {'a': visible['a']})
