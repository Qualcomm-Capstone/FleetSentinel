import { readFileSync, writeFileSync } from 'node:fs';
const base = new URL('../public/fixture/', import.meta.url);
const meta = JSON.parse(readFileSync(new URL('meta.json', base), 'utf8'));
const batches = JSON.parse(readFileSync(new URL('batches.json', base), 'utf8'));
const vehicles = meta.vehicles.map(vehicle => ({ ...vehicle, poses: batches[vehicle.vehicle_id]
  .flatMap(batch => batch.records).filter(r => r.c === 'ego_pose')
  .map(r => ({ t: r.t, lat: r.v.lat, lon: r.v.lon }))
  .filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lon) && Math.abs(p.lat) <= 90 && Math.abs(p.lon) <= 180)
  .sort((a, b) => a.t - b.t) }));
if (vehicles.some(v => !v.poses.length)) throw new Error('Missing recorded vehicle positions');
writeFileSync(new URL('fleet.json', base), JSON.stringify({ source: 'nuscenes-recording', duration_ms: meta.duration_ms, vehicles }));
console.log(`Fleet map: ${vehicles.length} recorded scenes, original coordinates retained`);
