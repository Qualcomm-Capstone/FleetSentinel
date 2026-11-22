import { describe, expect, it } from 'vitest';
import { filterRecordings, recordingDay, type Recording } from '../recordings';

const base: Recording = {
  id: 'drive', vehicle_id: 'AV-0001', title: 'Boston drive', kind: 'drive',
  source: 'nuscenes', location: 'boston-seaport', description: 'normal drive',
  tags: [], duration_s: 20, recorded_at: null, cameras: ['CAM_FRONT'], segments: [],
};
const rows: Recording[] = [
  base,
  { ...base, id: 'incident', kind: 'incident', title: 'Brake event',
    recorded_at: '2026-11-22T15:01:00Z', tags: ['hard-brake'] },
  { ...base, id: 'manual', kind: 'manual', vehicle_id: 'AV-0002',
    recorded_at: '2026-11-22T14:59:00Z' },
];
const filters = { kind: 'all', vehicle: '', date: '', search: '' };
const ids = (overrides: Partial<typeof filters>) =>
  filterRecordings(rows, { ...filters, ...overrides }).map(r => r.id);

describe('saved recording lookup', () => {
  it('never presents an ordinary drive as an incident', () => {
    expect(ids({ kind: 'incident' })).toEqual(['incident']);
  });
  it('limits map-linked playback to the exact selected vehicle', () => {
    expect(ids({ vehicle: 'AV-0002' })).toEqual(['manual']);
    expect(ids({ vehicle: 'vehicle-1' })).toEqual([]);
  });
  it('uses Korea capture dates and excludes records without a capture time', () => {
    expect(recordingDay(null)).toBeNull();
    expect(ids({ date: '2026-11-23' })).toEqual(['incident']);
    expect(ids({ date: '2026-11-22' })).toEqual(['manual']);
  });
  it('combines filters and searches metadata without changing classification', () => {
    expect(ids({ search: '  HARD-BRAKE ', vehicle: 'AV-0001', kind: 'incident' })).toEqual(['incident']);
    expect(ids({ search: 'hard-brake', kind: 'drive' })).toEqual([]);
    expect(ids({ search: 'boston', vehicle: 'AV-0002' })).toEqual(['manual']);
  });
});
