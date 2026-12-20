"""Bounded latest received locations for the local operator console."""
import math
import time

from .telemetry_codec import protobuf_row


class FleetState:
    def __init__(self, clock=time.time, limit=1000):
        self.clock, self.limit = clock, limit
        self.vehicles = {}

    def observe(self, batch):
        if batch.stream == "history":
            return
        for record in batch.records:
            if record.kind != 'signal':
                continue
            row = protobuf_row(record.kind, record.payload)
            if row['channel'] != 'ego_pose':
                continue
            numbers, strings = row['values_num'], row['values_str']
            lat, lon = numbers.get('lat'), numbers.get('lon')
            if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in (lat, lon)):
                continue
            if abs(lat) > 90 or abs(lon) > 180:
                continue
            sensor_us = row['sensor_time']
            old = self.vehicles.get(batch.vehicle_id)
            if old and old['scene_id'] == row['scene_id'] and old['sensor_us'] >= sensor_us:
                continue  # Retries and older samples do not make a stale position fresh.
            if old is None and len(self.vehicles) >= self.limit:
                del self.vehicles[min(self.vehicles, key=lambda k: self.vehicles[k]['received_at_ms'])]
            self.vehicles[batch.vehicle_id] = dict(
                vehicle_id=batch.vehicle_id, scene_id=row['scene_id'],
                scene_name=row['scene_id'], location=strings.get('location', ''),
                source=strings.get('source', 'nuscenes'), lat=lat, lon=lon,
                sensor_us=sensor_us, received_at_ms=round(self.clock() * 1000))

    def snapshot(self):
        now = round(self.clock() * 1000)
        return dict(source='mqtt', server_time_ms=now, vehicles=[
            dict(v, age_ms=max(0, now-v['received_at_ms']), stale=now-v['received_at_ms'] > 30_000)
            for v in sorted(self.vehicles.values(), key=lambda v: v['vehicle_id'])])
