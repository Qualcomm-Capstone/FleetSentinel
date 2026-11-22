import { useEffect, useRef, useState } from 'react';
import type { WebViewer } from '@rerun-io/web-viewer';
import { CAMERA_NAMES } from '../lib/recordings';

interface Props {
  url: string;
  camera: string;
  cameras: string[];
  onCameraChange: (camera: string) => void;
  sensors: boolean;
  layoutPrefix?: string;
}

const CAMERA_ORDER = ['CAM_FRONT','CAM_BACK','CAM_FRONT_LEFT','CAM_FRONT_RIGHT','CAM_BACK_LEFT','CAM_BACK_RIGHT'];

export function RecordingPlayer({url,camera,cameras,onCameraChange,sensors,layoutPrefix=""}:Props) {
  const [compact,setCompact]=useState(()=>window.matchMedia('(max-width:720px)').matches);
  useEffect(()=>{
    const query=window.matchMedia('(max-width:720px)');
    const resize=()=>setCompact(query.matches);
    query.addEventListener('change',resize);
    return ()=>query.removeEventListener('change',resize);
  },[]);
  const secondary=CAMERA_ORDER.filter(c=>c!==camera);
  const layoutUrl=`/replay-layouts/${layoutPrefix}${sensors?'sensors':camera+(compact?'-mobile':'')}.rbl`;
  const latestLayout=useRef(layoutUrl);
  latestLayout.current=layoutUrl;
  const appliedLayout=useRef('');

  const host=useRef<HTMLDivElement>(null);
  const viewer=useRef<WebViewer|null>(null);
  const [phase,setPhase]=useState<'loading'|'ready'|'error'>('loading');
  const [error,setError]=useState('');
  const [reload,setReload]=useState(0);
  const [playback,setPlayback]=useState({playing:false,position:0,duration:0});
  useEffect(()=>{
    const controller=new AbortController();
    const element=host.current;
    let instance:WebViewer|null=null, timer:ReturnType<typeof setInterval>|undefined;
    let initialized=false;
    setPhase('loading');setError('');setPlayback({playing:false,position:0,duration:0});
    const started=performance.now();
    void (async()=>{
      try {
        const response=await fetch(url,{method:'HEAD',signal:controller.signal});
        if(!response.ok)throw new Error('저장된 기록 파일을 찾을 수 없습니다.');
        const {WebViewer}=await import('@rerun-io/web-viewer');
        if(controller.signal.aborted||!host.current)return;
        instance=new WebViewer();viewer.current=instance;
        appliedLayout.current=latestLayout.current;
        await instance.start([url,appliedLayout.current],host.current,{hide_welcome_screen:true,width:'100%',height:'100%'});
        if(controller.signal.aborted){instance.stop();return;}
        for(const panel of ['top','blueprint','selection','time'] as const)instance.override_panel_state(panel,'hidden');
        timer=setInterval(()=>{
          if(!instance||controller.signal.aborted)return;
          const id=instance.get_active_recording_id();
          const range=id?instance.get_time_range(id,'sensor_time'):null;
          if(!id||!range||range.max<=range.min){
            if(performance.now()-started>60000){setError('기록을 읽지 못했습니다. 다시 불러오기를 눌러 주세요.');setPhase('error');clearInterval(timer);}
            return;
          }
          if(!initialized){instance.set_active_timeline(id,'sensor_time');instance.set_playing(id,false);instance.set_current_time(id,'sensor_time',range.min);initialized=true;setPhase('ready');}
          const time=instance.get_current_time(id,'sensor_time');
          setPlayback({playing:instance.get_playing(id),position:Math.max(0,(time-range.min)/1e9),duration:(range.max-range.min)/1e9});
        },100);
      } catch(e) {if(!controller.signal.aborted){setError(e instanceof Error?e.message:'기록을 불러오지 못했습니다.');setPhase('error');}}
    })();
    return ()=>{controller.abort();clearInterval(timer);instance?.stop();if(viewer.current===instance)viewer.current=null;element?.replaceChildren();};
  },[url,reload,layoutPrefix]);
  useEffect(()=>{
    if(phase==='ready'&&viewer.current&&appliedLayout.current!==layoutUrl){
      // Only replace the layout. Keep the loaded recording and its shared timeline.
      viewer.current.open(layoutUrl);
      appliedLayout.current=layoutUrl;
    }
  },[layoutUrl,phase]);
  function seek(seconds:number) {
    const v=viewer.current,id=v?.get_active_recording_id();if(!v||!id)return;
    const range=v.get_time_range(id,'sensor_time');if(!range)return;
    v.set_current_time(id,'sensor_time',range.min+Math.max(0,Math.min(seconds,(range.max-range.min)/1e9))*1e9);
  }
  function toggle() {
    const v=viewer.current,id=v?.get_active_recording_id();if(!v||!id)return;
    if(!playback.playing&&playback.position>=playback.duration-.1)seek(0);
    v.set_playing(id,!playback.playing);
  }
  return <div className="ar-player" data-testid="recording-player" data-state={phase} data-position={playback.position.toFixed(2)} data-duration={playback.duration.toFixed(2)} data-main-camera={camera}>
    <div className={`ar-picture ar-camera-wall ${sensors?'is-sensor-view':''}`}>
      <div ref={host} className="ar-viewer-host" />
      {!sensors&&<div className="ar-camera-tiles" role="group" aria-label="저장 카메라 화면">
        <div className="ar-camera-tile ar-camera-main" data-camera={camera}>
          <span className="ar-tile-title"><b>MAIN</b>{CAMERA_NAMES[camera]}</span>
          <span className="ar-main-indicator">RECORDED · {playback.position.toFixed(1)}s</span>
        </div>
        {secondary.map((c,i)=><button key={c} className={`ar-camera-tile ar-camera-side ar-camera-slot-${i}`} data-camera={c}
          aria-label={`${CAMERA_NAMES[c]} 카메라를 메인으로`} disabled={phase!=='ready'||!cameras.includes(c)}
          onClick={()=>onCameraChange(c)}>
          <span className="ar-tile-title">{CAMERA_NAMES[c]}<i>↗</i></span>
          <span className="ar-promote-hint">{cameras.includes(c)?'메인으로 보기':'기록 없음'}</span>
        </button>)}
      </div>}
      {sensors&&<span className="ar-recorded-badge">RECORDED <i />센서 함께 보기</span>}
      {phase!=='ready'&&<div className="ar-loading" role="status"><span className="ar-play-symbol">▷</span><strong>{phase==='error'?'기록을 재생할 수 없습니다':'저장된 장면을 불러오고 있습니다'}</strong><p>{phase==='error'?error:'잠시 후 카메라 영상과 재생 타임라인이 표시됩니다.'}</p>{phase==='error'&&<button className="lc-secondary" onClick={()=>setReload(n=>n+1)}>다시 불러오기</button>}</div>}
    </div>
    <div className="ar-player-controls">
      <button className="lc-primary" disabled={phase!=='ready'} aria-label={playback.playing?'저장 영상 일시정지':'저장 영상 재생'} onClick={toggle}>{playback.playing?'Ⅱ 일시정지':'▶ 재생'}</button>
      <button className="ar-skip" disabled={phase!=='ready'} onClick={()=>seek(playback.position-5)} aria-label="5초 이전">−5초</button>
      <input type="range" aria-label="저장 영상 재생 위치" min="0" max={playback.duration||1} step=".05" disabled={phase!=='ready'} value={Math.min(playback.position,playback.duration)} onChange={e=>seek(Number(e.target.value))} />
      <button className="ar-skip" disabled={phase!=='ready'} onClick={()=>seek(playback.position+5)} aria-label="5초 이후">+5초</button>
      <span>{playback.position.toFixed(1)} / {playback.duration.toFixed(1)}초</span>
    </div>
  </div>;
}
