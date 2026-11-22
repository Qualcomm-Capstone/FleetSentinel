import { existsSync, readFileSync, writeFileSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { resolve, sep } from 'node:path';
const publicRoot=realpathSync(fileURLToPath(new URL('../public/',import.meta.url)));
const read=(name)=>JSON.parse(readFileSync(resolve(publicRoot,name),'utf8'));
const available=(url)=>{
  if(typeof url!=='string'||!url.startsWith('/rrd/')||!url.endsWith('.rrd')||url.includes('..')||url.includes('%')) return false;
  const p=resolve(publicRoot,'.'+url);
  return existsSync(p)&&realpathSync(p).startsWith(publicRoot+sep);
};
const cameras=['CAM_FRONT','CAM_FRONT_LEFT','CAM_FRONT_RIGHT','CAM_BACK','CAM_BACK_LEFT','CAM_BACK_RIGHT'];
const records=[];
for(const clip of read('fixture/clips.json')) {
  const url=`/rrd/${clip.scene_name}.rrd`;
  if(!available(url))continue;
  records.push({id:clip.clip_id,vehicle_id:clip.vehicle_id,title:clip.scene_name,kind:'drive',source:'nuscenes',location:clip.location,
    description:clip.description,tags:clip.tags,duration_s:clip.duration_s,recorded_at:null,cameras,
    segments:[{id:clip.clip_id,label:'전체 주행',url,offset_s:0,duration_s:clip.duration_s}]});
}
if(existsSync(resolve(publicRoot,'rrd/webots/manifest.json'))) {
  const capture=read('rrd/webots/manifest.json');
  const start=capture.segments?.[0]?.start_us;
  if(capture.source==='webots'&&Number.isFinite(start)) {
    const segments=capture.segments.map((s,i)=>({id:`${capture.run_id}-${i}`,label:`구간 ${i+1}`,url:`/rrd/webots/${s.file}`,
      offset_s:(s.start_us-start)/1e6,duration_s:Math.max(0,((capture.segments[i+1]?.start_us ?? start+capture.simulation_seconds*1e6)-s.start_us)/1e6)}));
    if(segments.length&&segments.every(s=>available(s.url)))records.push({id:`webots-${capture.run_id}`,vehicle_id:capture.vehicle_id||null,
      title:'Webots 테스트 주행',kind:'drive',source:'webots',location:'webots:fleet_sensors',description:'카메라와 센서를 함께 수집한 시뮬레이터 주행 기록',tags:[],duration_s:capture.simulation_seconds,
      recorded_at:new Date(start/1000).toISOString(),cameras,segments});
  }
}
// Optional locally prepared event recordings. Only explicitly classified events are incidents;
// publishing a catalogue entry never implies that an unfinished upload is playable.
const custom=resolve(publicRoot,'recordings/catalog.json');
if(existsSync(custom))for(const r of read('recordings/catalog.json')) {
  if(!['incident','manual','drive'].includes(r.kind)||!r.id||!Array.isArray(r.segments)||!r.segments.length||!r.segments.every(s=>available(s.url)))throw new Error('Invalid or unavailable local recording');
  if(records.some(old=>old.id===r.id))throw new Error('Duplicate recording ID');
  records.push(r);
}
writeFileSync(resolve(publicRoot,'fixture/recordings.json'),JSON.stringify({records}));
console.log(`Archive: ${records.length} playable recordings (${records.filter(r=>r.kind==='incident').length} incident records)`);
