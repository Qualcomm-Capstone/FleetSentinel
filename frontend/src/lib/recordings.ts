export type RecordingKind='drive'|'incident'|'manual';
export interface RecordingSegment { id:string; label:string; url:string; offset_s:number; duration_s:number }
export interface Recording { id:string; vehicle_id:string|null; title:string; kind:RecordingKind; source:string; location:string; description:string; tags:string[]; duration_s:number; recorded_at:string|null; cameras:string[]; segments:RecordingSegment[] }
export const CAMERA_NAMES:Record<string,string>={CAM_FRONT:'전방',CAM_FRONT_LEFT:'전방 좌측',CAM_FRONT_RIGHT:'전방 우측',CAM_BACK:'후방',CAM_BACK_LEFT:'후방 좌측',CAM_BACK_RIGHT:'후방 우측'};
export const KIND_NAMES:Record<RecordingKind,string>={drive:'주행 기록',incident:'사고·이상',manual:'수동 저장'};
export function recordingDay(value:string|null) { return value?new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Seoul',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date(value)):null; }
export function filterRecordings(rows:Recording[],filters:{kind:string;vehicle:string;date:string;search:string}) {
  const q=filters.search.trim().toLocaleLowerCase();
  return rows.filter(r=>(filters.kind==='all'||r.kind===filters.kind)&&(!filters.vehicle||r.vehicle_id===filters.vehicle)&&(!filters.date||recordingDay(r.recorded_at)===filters.date)&&(!q||[r.title,r.vehicle_id,r.location,r.description,r.id,...r.tags].join(' ').toLocaleLowerCase().includes(q)));
}
