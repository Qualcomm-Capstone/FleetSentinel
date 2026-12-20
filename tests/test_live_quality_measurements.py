from fleetsentinel_ingest.nuscenes_player import SensorEvent
from tests.live_quality_support import QualityObserver, counter_rate, percentile, repeated_camera_events
from tests.live_quality_support import measured_rows, max_sample_interval


def test_preparation_gap_is_separate_but_measured_phase_gaps_are_rejected():
    rows = [dict(time=0, phase='setup'), dict(time=4, phase='setup'),
            dict(time=8, phase='baseline'), dict(time=8.5, phase='baseline'),
            dict(time=9, phase='limited')]
    assert max_sample_interval(rows) == 4
    assert max_sample_interval(measured_rows(rows)) == .5
    rows.append(dict(time=12, phase='recovery'))
    assert max_sample_interval(measured_rows(rows)) == 3


def test_rates_do_not_bridge_reconnections_or_counter_resets():
    old = dict(id='rtp-1', bytesReceived=1000)
    assert counter_rate(old, dict(id='rtp-1', bytesReceived=1600), 'bytesReceived', .5) == 1200
    assert counter_rate(old, dict(id='rtp-2', bytesReceived=1600), 'bytesReceived', .5) is None
    assert counter_rate(old, dict(id='rtp-1', bytesReceived=10), 'bytesReceived', .5) is None
    assert counter_rate(None, old, 'bytesReceived', .5) is None


def test_repeated_source_keeps_camera_payload_and_monotonic_clock():
    events = [SensorEvent(1_000_000, 'raw', '/camera/CAM_FRONT', filename='front.jpg'),
              SensorEvent(1_000_010, 'raw', '/camera/CAM_BACK', filename='back.jpg'),
              SensorEvent(1_000_015, 'raw', '/lidar/LIDAR_TOP', filename='lidar.bin'),
              SensorEvent(1_083_333, 'signal', 'speed', row={'sensor_time':1_083_333})]
    result = list(repeated_camera_events(events, 1))
    assert all(a.sensor_time<=b.sensor_time for a,b in zip(result,result[1:]))
    assert all(e.sensor_time<1_000_000 for e in result)
    assert {e.filename for e in result if e.kind=='raw'} == {'front.jpg','back.jpg'}
    assert all(e.row['sensor_time']==e.sensor_time for e in result if e.row)


def test_missing_observations_are_not_zero_latency():
    assert percentile([None, .1, .2, 2.0], .95) == 2.0
    assert percentile([None], .95) is None


def test_export_preserves_counters_when_instantaneous_rate_is_zero(tmp_path):
    observer=QualityObserver('test',tmp_path,None,{},(1,2),'media','proxy',{})
    row={'time':100.,'collect_seconds':.01,'browsers':{},'resources':{},
         'senders':{'CAM_FRONT':{'outbound_bytes':123456,'send_bps':0.,'encode_calls':12,'encode_seconds':.2}}}
    observer.render(row)
    assert 'fleet_live_outbound_bytes_total{run="test",camera="CAM_FRONT"} 123456' in observer.text
    assert 'fleet_live_encode_calls_total{run="test",camera="CAM_FRONT"} 12' in observer.text
    observer.raw.close()
