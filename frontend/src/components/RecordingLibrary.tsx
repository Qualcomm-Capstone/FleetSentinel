import { useEffect, useMemo, useState } from 'react';
import { RecordingPlayer } from './RecordingPlayer';
import { KIND_NAMES, filterRecordings, type Recording } from '../lib/recordings';
import { regionName } from '../lib/fleetMap';
import '../styles/archive.css';

function recordedTime(value:string|null) {return value?new Intl.DateTimeFormat('ko-KR',{timeZone:'Asia/Seoul',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}).format(new Date(value)):'수집 시각 미등록';}
function RecordDetail({record}:{record:Recording}) {
  const [segment,setSegment]=useState(0);
  const [camera,setCamera]=useState(record.cameras.includes('CAM_FRONT')?'CAM_FRONT':record.cameras[0]||'CAM_FRONT');
  const [sensors,setSensors]=useState(false);
  const current=record.segments[segment]!;
  return <>
    <div className="ar-selected-title"><div><span className="lc-eyebrow">RECORDING REVIEW</span><h2>{record.title}</h2><p>{record.vehicle_id||'차량 ID 미등록'} · {regionName(record.location)}</p></div><span className="ar-kind">{KIND_NAMES[record.kind]}</span></div>
    <div className="ar-review-grid">
      <section className="ar-player-panel" aria-label="저장 기록 재생">
        <div className="ar-player-toolbar">
          <span><i className="lc-dot" />{sensors?'센서 함께 보기':'전체 카메라'}<b className="ar-sync-label">동일 시점 재생</b></span>
          <div className="ar-wall-actions">
            <button className="lc-secondary" onClick={()=>{setCamera('CAM_FRONT');setSensors(false);}} disabled={camera==='CAM_FRONT'&&!sensors}>전방을 메인으로</button>
            <button className="lc-secondary" aria-pressed={sensors} onClick={()=>setSensors(v=>!v)}>{sensors?'카메라 화면으로':'센서 함께 보기'}</button>
          </div>
        </div>
        <RecordingPlayer key={current.id} url={current.url} camera={camera} cameras={record.cameras} onCameraChange={setCamera} sensors={sensors} layoutPrefix={record.source==='nuscenes'?'nuscenes-':''} />
        {record.segments.length>1&&<div className="ar-segments"><span>저장 구간</span>{record.segments.map((s,i)=><button key={s.id} aria-pressed={segment===i} onClick={()=>setSegment(i)}>{s.label}<small>{s.offset_s.toFixed(0)}–{(s.offset_s+s.duration_s).toFixed(0)}초</small></button>)}</div>}
        <div className="ar-player-note">작은 영상을 누르면 메인 화면으로 바뀝니다. 타임라인을 이동하면 모든 카메라가 같은 시점으로 이동합니다.</div>
      </section>
      <aside className="ar-record-detail" aria-label="저장 기록 정보"><h3>기록 정보</h3><dl><div><dt>구분</dt><dd>{KIND_NAMES[record.kind]}</dd></div><div><dt>차량</dt><dd>{record.vehicle_id||'미등록'}</dd></div><div><dt>수집 시각</dt><dd>{recordedTime(record.recorded_at)}</dd></div><div><dt>전체 길이</dt><dd>{record.duration_s.toFixed(1)}초</dd></div><div><dt>데이터 원천</dt><dd>{record.source==='webots'?'Webots 시뮬레이션':record.source==='nuscenes'?'nuScenes 주행 기록':record.source}</dd></div><div><dt>카메라</dt><dd>{record.cameras.length}대</dd></div></dl><div className="ar-context"><span>기록 내용</span><p>{record.description}</p></div>{record.kind==='drive'&&<p className="ar-classification-note">일반 주행 기록입니다. 사고·이상 탐지 기록으로 분류되지 않았습니다.</p>}</aside>
    </div>
  </>;
}
export function RecordingLibrary({initialVehicleId=''}:{initialVehicleId?:string}) {
  const [records,setRecords]=useState<Recording[]>([]);
  const [loading,setLoading]=useState(true);
  const [error,setError]=useState('');
  const [kind,setKind]=useState('all');
  const [vehicle,setVehicle]=useState(initialVehicleId);
  const [date,setDate]=useState('');
  const [search,setSearch]=useState('');
  const [selected,setSelected]=useState('');
  const [reload,setReload]=useState(0);
  useEffect(()=>{
    const ctrl=new AbortController();setLoading(true);setError('');
    fetch('/fixture/recordings.json',{signal:ctrl.signal,cache:'no-store'}).then(async r=>{
      if(!r.ok)throw new Error('저장 기록 목록을 불러오지 못했습니다.');
      const value=await r.json();
      if(!Array.isArray(value.records))throw new Error('저장 기록 목록을 확인할 수 없습니다.');
      if(!ctrl.signal.aborted)setRecords(value.records.sort((a:Recording,b:Recording)=>(b.recorded_at?Date.parse(b.recorded_at):0)-(a.recorded_at?Date.parse(a.recorded_at):0)));
    }).catch(e=>{if(!ctrl.signal.aborted)setError(e.message);}).finally(()=>{if(!ctrl.signal.aborted)setLoading(false);});
    return ()=>ctrl.abort();
  },[reload]);
  const filtered=useMemo(()=>filterRecordings(records,{kind,vehicle,date,search}),[records,kind,vehicle,date,search]);
  const current=filtered.find(r=>r.id===selected)||filtered[0];
  const vehicleIds=[...new Set([...records.map(r=>r.vehicle_id).filter((v):v is string=>!!v),...(initialVehicleId?[initialVehicleId]:[])])];
  function reset(){setKind('all');setVehicle('');setDate('');setSearch('');}
  return <div className="ar-layout">
    <aside className="ar-sidebar" aria-label="저장 기록 필터"><span className="lc-eyebrow">RECORDING LIBRARY</span><h2>저장 기록</h2><p>확인할 순간을 찾아<br/>다시 살펴보세요.</p><div className="ar-types" role="group" aria-label="기록 유형">{[['all','전체 기록'],['incident','사고·이상'],['manual','수동 저장'],['drive','주행 기록']].map(([value,name])=><button key={value} aria-pressed={kind===value} onClick={()=>setKind(value!)}><span>{name}</span><b>{records.filter(r=>value==='all'||r.kind===value).length}</b></button>)}</div><div className="ar-sidebar-note">재생할 수 있는 저장 기록을 표시합니다. 업로드 대기 중인 요청은 라이브 관제 화면에서 확인할 수 있습니다.</div></aside>
    <section className="ar-main"><div className="ar-heading"><div><span className="lc-eyebrow">REVIEW & PLAYBACK</span><h1>저장된 장면 다시 보기</h1><p>차량과 수집 시점으로 기록을 찾아 카메라 영상과 센서를 확인하세요.</p></div><span className="ar-record-count"><strong>{records.length.toString().padStart(2,'0')}</strong>재생 가능한 기록</span></div>
      <div className="ar-filters"><label className="ar-search">기록 검색<input aria-label="기록 검색" placeholder="차량 · 지역 · 기록 이름" value={search} onChange={e=>setSearch(e.target.value)} /></label><label>차량<select aria-label="저장 기록 차량" value={vehicle} onChange={e=>setVehicle(e.target.value)}><option value="">전체 차량</option>{vehicleIds.map(v=><option key={v}>{v}</option>)}</select></label><label>수집 날짜<input aria-label="수집 날짜" type="date" value={date} onChange={e=>setDate(e.target.value)} /></label><button className="lc-secondary" onClick={reset}>필터 초기화</button></div>
      {loading?<div className="ar-empty" role="status"><strong>저장 기록을 불러오고 있습니다</strong></div>:error?<div className="ar-empty" role="alert"><strong>{error}</strong><button className="lc-secondary" onClick={()=>setReload(n=>n+1)}>다시 불러오기</button></div>:!current?<div className="ar-empty"><span>▷</span><h2>{kind==='incident'?'등록된 사고·이상 기록이 없습니다':'조건에 맞는 저장 기록이 없습니다'}</h2><p>{kind==='incident'?'주행 기록을 사고 영상으로 분류하지 않습니다. 다른 기록 유형을 선택해 확인할 수 있습니다.':'다른 차량이나 날짜를 선택하거나 전체 기록을 확인하세요.'}</p><button className="lc-secondary" onClick={reset}>전체 기록 보기</button></div>:<>
        <div className="ar-record-list" role="group" aria-label="재생할 기록 선택">{filtered.map(r=><button key={r.id} className={current.id===r.id?'is-selected':''} aria-pressed={current.id===r.id} onClick={()=>setSelected(r.id)}><span className="ar-card-icon">▷</span><span><strong>{r.title}</strong><small>{r.vehicle_id||'Webots'} · {r.duration_s.toFixed(1)}초</small><em>{recordedTime(r.recorded_at)}</em></span><span className="ar-card-kind">{KIND_NAMES[r.kind]}</span></button>)}</div>
        <RecordDetail key={current.id} record={current} />
      </>}
      <footer className="lc-page-footer"><span>FLEETSENTINEL / RECORDING LIBRARY</span><span>저장 기록 · 구간 탐색 · 카메라 재생</span></footer>
    </section>
  </div>;
}
