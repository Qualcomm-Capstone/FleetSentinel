export interface Pose { t: number; lat: number; lon: number }
export interface FleetLocation { vehicle_id: string; scene_name: string; location: string; lat: number; lon: number; sensor_us: number; source: string; stale: boolean; received_at_ms?: number }
export interface FleetRecording { duration_ms: number; vehicles: { vehicle_id: string; scene_name: string; location: string; poses: Pose[] }[] }
export function poseAt(poses: Pose[], time: number): Pose {
  if (!poses.length) throw new Error('No recorded positions');
  let lo=0, hi=poses.length;
  while (lo<hi) { const mid=(lo+hi)>>>1; if (poses[mid]!.t<=time) lo=mid+1; else hi=mid; }
  return poses[Math.max(0,lo-1)]!;
}
export function regionName(region: string): string {
  return ({'boston-seaport':'보스턴 · Seaport','singapore-onenorth':'싱가포르 · one-north','singapore-queenstown':'싱가포르 · Queenstown','singapore-hollandvillage':'싱가포르 · Holland Village','webots:fleet_sensors':'Webots 테스트 구역'} as Record<string,string>)[region] || region || '지역 미확인';
}
