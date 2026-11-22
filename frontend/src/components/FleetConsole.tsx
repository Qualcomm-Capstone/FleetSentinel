import { useEffect, useMemo, useState } from 'react';
import { FleetMap } from './FleetMap';
import { RecordingLibrary } from './RecordingLibrary';
import { LiveCamera } from './LiveCamera';
import { TelemetryStore } from '../lib/telemetryStore';
import { poseAt, type FleetRecording, type FleetLocation, regionName } from '../lib/fleetMap';
import '../styles/live.css';
import '../styles/fleet.css';
import 'maplibre-gl/dist/maplibre-gl.css';

export function FleetConsole() {
  const query = new URLSearchParams(location.search);
  const [mode, setMode] = useState<'map' | 'live' | 'archive'>(query.get('view') === 'archive' ? 'archive' : query.get('view') === 'live' ? 'live' : 'map');
  const [archiveVehicle,setArchiveVehicle]=useState(query.get('view')==='archive'?query.get('vehicle')||'':'');
  const [source, setSource] = useState<'recording' | 'received'>(query.has('vehicle') ? 'received' : 'recording');
  const [selected, setSelected] = useState(query.get('vehicle') || 'AV-0002');
  const [region, setRegion] = useState(query.has('vehicle') ? 'all' : 'boston-seaport');
  const [recording, setRecording] = useState<FleetRecording | null>(null);
  const [received, setReceived] = useState<FleetLocation[]>([]);
  const [recordError, setRecordError] = useState('');
  const [receiveError, setReceiveError] = useState('');
  const [elapsed, setElapsed] = useState(0);
  const [playing, setPlaying] = useState(true);
  const [follow, setFollow] = useState(false);
  const [fitKey, setFitKey] = useState(0);
  const store = useMemo(() => new TelemetryStore(), [source]);

  useEffect(() => {
    const ctrl = new AbortController();
    fetch('/fixture/fleet.json', { signal: ctrl.signal }).then(r => {
      if (!r.ok) throw new Error('주행 기록을 불러오지 못했습니다.');
      return r.json();
    }).then(setRecording).catch(e => { if (!ctrl.signal.aborted) setRecordError(String(e.message)); });
    return () => ctrl.abort();
  }, []);
  useEffect(() => {
    const ctrl = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const r = await fetch('/api/fleet', { signal: ctrl.signal });
        if (!r.ok) throw new Error('차량 위치 API에 연결할 수 없습니다.');
        const body = await r.json();
        if (!ctrl.signal.aborted) { setReceived(body.vehicles); setReceiveError(''); }
      } catch (e) { if (!ctrl.signal.aborted) setReceiveError(e instanceof Error ? e.message : '위치 수신 오류'); }
      if (!ctrl.signal.aborted) timer = setTimeout(refresh, 1000);
    }
    void refresh();
    return () => { ctrl.abort(); clearTimeout(timer); };
  }, []);
  useEffect(() => {
    if (!playing || !recording || source !== 'recording' || mode !== 'map') return;
    let last = performance.now();
    const timer = setInterval(() => {
      const now = performance.now(), step = now-last; last=now;
      setElapsed(t => Math.min(recording.duration_ms, t+step));
    }, 100);
    return () => clearInterval(timer);
  }, [playing, recording, source, mode]);

  const vehicles: FleetLocation[] = useMemo(() => source === 'received' ? received :
    (recording?.vehicles ?? []).map(v => ({ ...v, ...poseAt(v.poses, elapsed), source: 'nuscenes', sensor_us: poseAt(v.poses, elapsed).t * 1000, stale: false })),
  [source, received, recording, elapsed]);
  useEffect(() => {
    for (const v of vehicles) {
      const state = store.ensureVehicle(v.vehicle_id, { location: v.location, sceneName: v.scene_name });
      const t=v.sensor_us/1000;
      if (!state.pos || state.lastT !== t) {
        if (state.lastT > t) state.trail.length=0;
        store.ingestSignals({ vehicle_id: v.vehicle_id, t, n: 1, records: [{ e: `${v.vehicle_id}:${t}`, c: 'ego_pose', t, v: { lat: v.lat, lon: v.lon } }] });
      }
    }
  }, [vehicles, store]);
  const regions = [...new Set(vehicles.map(v => v.location))];
  const visibleIds = useMemo(() => vehicles.filter(v => region === 'all' || region === v.location).map(v => v.vehicle_id), [vehicles.map(v => `${v.vehicle_id}:${v.location}`).join('|'), region]);
  const vehicle = vehicles.find(v => v.vehicle_id === selected);
  const finished = !!recording && elapsed >= recording.duration_ms;
  const error = source === 'recording' ? recordError : receiveError;
  function changeSource(next: typeof source) {
    setSource(next); setFollow(false); setMode('map'); setFitKey(k => k+1);
    setRegion(next === 'recording' ? 'boston-seaport' : 'all');
    setSelected(next === 'recording' ? 'AV-0002' : received[0]?.vehicle_id || 'vehicle-1');
  }
  function choose(id: string) {
    setSelected(id); setFollow(true);
    const v=vehicles.find(v => v.vehicle_id===id);
    if (v) setRegion(v.location);
  }
  function live() {
    if (source === 'recording') {
      setSource('received'); setRegion('all'); setSelected(received[0]?.vehicle_id || 'vehicle-1');
    }
    setMode('live');
  }
  return <main className="fleet-shell live-camera">
    <header className="lc-header fc-header">
      <a className="lc-brand" href="/live.html" aria-label="FleetSentinel 관제 홈"><span className="lc-brand-mark">F<span /></span>Fleet<span>Sentinel</span></a>
      <nav aria-label="관제 화면"><button aria-current={mode==='map'?'page':undefined} onClick={()=>setMode('map')}>전체 차량 지도</button><button aria-current={mode==='live'?'page':undefined} onClick={live}>라이브 관제</button><button aria-current={mode==='archive'?'page':undefined} onClick={()=>{setArchiveVehicle('');setMode('archive');}}>저장 기록</button><a href="/operations.html">운행 통계</a></nav>
      <span className="lc-header-label">FLEET OPERATIONS</span>
    </header>
    {mode==='archive' ? <RecordingLibrary key={archiveVehicle} initialVehicleId={archiveVehicle} /> : mode==='live' ? <LiveCamera key={selected} vehicle={selected} /> : <div className="fc-layout">
      <aside className="fc-sidebar" aria-label="차량 목록">
        <div className="fc-list-title"><h2>관제 차량</h2><span>{vehicles.length.toString().padStart(2,'0')}</span></div>
        <label className="fc-source-label">위치 데이터<select aria-label="위치 데이터" value={source} onChange={e=>changeSource(e.target.value as typeof source)}><option value="recording">nuScenes 기록 재생</option><option value="received">실제 수신 차량</option></select></label>
        <div className="fc-vehicles">{vehicles.map(v=><button className={selected===v.vehicle_id?'is-selected':''} aria-pressed={selected===v.vehicle_id} key={v.vehicle_id} onClick={()=>choose(v.vehicle_id)}><span className="fc-car-symbol">↗</span><span><strong>{v.vehicle_id}</strong><small>{regionName(v.location)}</small><em>{source==='recording'?v.scene_name:v.stale?'마지막 수신 위치':v.source==='webots'?'Webots 시뮬레이션':'위치 수신 중'}</em></span><i className={`lc-dot ${source==='received'&&!v.stale&&!receiveError?'is-live':''}`} /></button>)}</div>
        {!vehicles.length && <p className="fc-muted">{error || (source==='received'?'차량의 첫 위치 수신을 기다리고 있습니다.':'주행 기록을 불러오는 중입니다.')}</p>}
        <div className="fc-source-note"><span>{source==='recording'?'RECORDED SCENES':'VEHICLE TELEMETRY'}</span><p>{source==='recording'?'서로 다른 시점에 수집한 주행 장면을 차량별로 배정했습니다. 실제 동시 운행 기록은 아닙니다.':'차량에서 수신한 위치입니다. 30초 이상 갱신되지 않으면 마지막 수신 위치로 표시합니다.'}</p></div>
      </aside>
      <section className="fc-main">
        <div className="fc-heading"><div><span className="lc-eyebrow">FLEET OVERVIEW</span><h1>차량 위치<span className="lc-state-pill">{source==='recording'?'기록 재생':'실제 수신'}</span></h1><p>전체 위치를 살펴보고 확인할 차량을 선택하세요.</p></div><div className="fc-total"><strong>{vehicles.length.toString().padStart(2,'0')}</strong><span>차량 · {regions.length}개 지역</span></div></div>
        {error && <p role="alert" className="fc-error">{error} {source==='received'?'마지막 위치는 갱신되지 않고 있습니다.':''}</p>}
        <div className="fc-grid">
          <section className="fc-map-panel" aria-label="전체 차량 위치 지도">
            <div className="fc-map-tools"><select aria-label="지도 지역" value={region} onChange={e=>{const next=e.target.value;setRegion(next);setFollow(false);setFitKey(k=>k+1);if(next!=='all'&&vehicle?.location!==next)setSelected(vehicles.find(v=>v.location===next)?.vehicle_id||'');}}><option value="all">전체 지역</option>{regions.map(r=><option key={r} value={r}>{regionName(r)}</option>)}</select><button onClick={()=>{setFollow(false);setFitKey(k=>k+1);}}>표시 차량 모두 보기</button><label><input type="checkbox" checked={follow} onChange={e=>setFollow(e.target.checked)} />선택 차량 따라가기</label></div>
            <div className="fc-map-stage"><FleetMap key={source} selectedId={selected} onSelect={choose} follow={follow} showObjects={false} store={store} visibleIds={visibleIds} fitKey={fitKey} />{!visibleIds.length&&<div className="fc-map-empty">{error || '수신된 위치가 없습니다'}</div>}</div>
            <div className="fc-map-footer"><span><i className="lc-dot" />{source==='recording'?'nuScenes 원본 좌표 · 기록 재생':'차량 수신 위치 · 1초마다 확인'}</span><span>{visibleIds.length}대 표시</span></div>
            {source==='recording'&&recording&&<div className="fc-playback"><button aria-label={playing&&!finished?'재생 일시정지':'기록 재생'} onClick={()=>{if(finished){setElapsed(0);setPlaying(true);}else setPlaying(p=>!p);}}>{playing&&!finished?'Ⅱ 일시정지':'▶ 재생'}</button><input aria-label="기록 재생 시점" type="range" min="0" max={recording.duration_ms} step="100" value={elapsed} onChange={e=>setElapsed(Number(e.target.value))} /><span>{(elapsed/1000).toFixed(1)} / {(recording.duration_ms/1000).toFixed(1)}초</span></div>}
          </section>
          <aside className="fc-details" aria-label="선택 차량 상세">
            <span className="lc-eyebrow">SELECTED VEHICLE</span><h2>{vehicle?.vehicle_id || '차량을 선택하세요'}</h2><p className="fc-muted">{vehicle?regionName(vehicle.location):'지도 또는 목록에서 선택할 수 있습니다.'}</p>
            {vehicle&&<><div className="fc-detail-status">{source==='recording'?'nuScenes 기록 재생':receiveError?'수신 연결 오류':vehicle.stale?'마지막 수신 위치':vehicle.source==='webots'?'Webots 위치 수신 중':'차량 위치 수신 중'}</div><dl><div><dt>위도</dt><dd data-testid="fleet-lat">{vehicle.lat.toFixed(6)}</dd></div><div><dt>경도</dt><dd data-testid="fleet-lon">{vehicle.lon.toFixed(6)}</dd></div><div><dt>{source==='recording'?'주행 장면':'데이터 원천'}</dt><dd>{source==='recording'?vehicle.scene_name:vehicle.source}</dd></div><div><dt>{source==='recording'?'장면 내 시점':'마지막 수신'}</dt><dd>{source==='recording'?`${(vehicle.sensor_us/1e6).toFixed(1)}초`:vehicle.received_at_ms?new Date(vehicle.received_at_ms).toLocaleTimeString('ko-KR',{hour12:false}):'—'}</dd></div></dl>{source==='recording'?<><p className="fc-detail-note">저장된 주행 기록입니다. 라이브 영상은 현재 연결된 수신 차량에서 확인할 수 있습니다.</p><button className="lc-secondary lc-full" onClick={()=>changeSource('received')}>실제 수신 차량 보기 →</button></>:<><p className="fc-detail-note">{vehicle.source==='webots'?'시뮬레이터에 설정된 기준 좌표입니다. 실제 도로 주행 위치는 아닙니다.':'선택 차량의 카메라로 현재 장면을 확인하세요.'}</p><button className="lc-primary lc-full" onClick={live}>이 차량 라이브 관제 →</button></>}<button className="lc-secondary lc-full ar-map-link" onClick={()=>{setArchiveVehicle(vehicle.vehicle_id);setMode('archive');}}>이 차량 저장 기록 →</button></>}
          </aside>
        </div>
        <footer className="lc-page-footer"><span>FLEETSENTINEL / VEHICLE MONITORING</span><span>지도 · 차량 선택 · 라이브 관제</span></footer>
      </section>
    </div>}
  </main>;
}
