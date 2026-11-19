from fleetsentinel_ingest.fleet_state import FleetState
from fleetsentinel_ingest.mqtt_contract import Batch, Record
from fleetsentinel_ingest.telemetry_codec import encode_signal


def batch(vehicle='one', stamp=1000, lat=42.35, lon=-71.05, scene='scene-1'):
    payload = encode_signal(dict(scene_id=scene, channel='ego_pose', sensor_time=stamp, log_time=stamp,
                                 values_num={'lat': lat, 'lon': lon}, values_vec={},
                                 values_str={'location': 'boston-seaport'}))
    return Batch.create(vehicle, 'boot', 'status', [Record(0, 'signal', payload, 1000)])


def test_vehicle_identity_coordinates_and_staleness_survive_retries():
    now=[10.0]; state=FleetState(lambda:now[0]);state.observe(batch())
    now[0]=41;state.observe(batch());state.observe(batch(stamp=500,lat=1))
    item=state.snapshot()['vehicles'][0]
    assert (item['vehicle_id'],item['lat'],item['lon'],item['sensor_us'])==('one',42.35,-71.05,1000)
    assert item['stale'] and item['age_ms']==31000
    state.observe(batch(stamp=2000,lat=42.36))
    assert not state.snapshot()['vehicles'][0]['stale']

def test_multiple_cities_keep_their_vehicle_coordinates():
    state=FleetState()
    state.observe(batch('boston'));state.observe(batch('singapore',lat=1.3,lon=103.8))
    assert [(v['vehicle_id'],v['lat'],v['lon']) for v in state.snapshot()['vehicles']]==[
        ('boston',42.35,-71.05),('singapore',1.3,103.8)]

def test_invalid_coordinates_do_not_replace_valid_position():
    state=FleetState();state.observe(batch())
    for lat,lon in [(float('nan'),-71),(95,-71),(42,181)]:state.observe(batch(stamp=2000,lat=lat,lon=lon))
    assert state.snapshot()['vehicles'][0]['sensor_us']==1000

def test_cardinality_is_bounded_and_new_scene_may_reset_sensor_time():
    now=[1.0];state=FleetState(lambda:now[0],limit=2)
    state.observe(batch('one'));now[0]=2;state.observe(batch('two'));now[0]=3;state.observe(batch('three'))
    assert set(state.vehicles)=={'two','three'}
    state.observe(batch('two',stamp=1,scene='new-scene'))
    assert state.vehicles['two']['sensor_us']==1
