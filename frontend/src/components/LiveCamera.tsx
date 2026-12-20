import { useEffect, useRef, useState } from "react";
import { LiveReceiver, UnsupportedLiveCodec, liveRequest, type LiveView, type FrameMeasurement } from "../lib/live";
import { displayMeasurement, mergeSignals, signalAt, signalLabels, signalTrace, type SignalName, type LiveSignals } from "../lib/liveSignals";
import "../styles/live.css";

interface SavedInterval {
  request_id: string;
  viewer: string;
  mode: "video" | "analysis";
  state: string;
  partial?: boolean;
  missing?: number[][];
  error?: string;
  file_ids?: string[];
  uploaded_file_ids?: string[];
  camera?: string;
  start_us?: number;
  end_us?: number;
  acknowledged?: boolean;
  retry_command_id?: string;
  previous_request_id?: string;
  reason_code?: string | null;
  retained_now?: boolean | null;
}
const SAVE_STATES: Record<string, string> = {
  REQUESTED: "요청 전달 중", QUEUED: "차량 원본 확보 · 추출 대기", PACKAGING: "원본 구간 추출 중",
  READY: "원본 업로드·검증 대기", COMPLETED: "서버 저장 완료", FAILED: "저장 실패",
  REJECTED: "요청 거절", EXPIRED: "요청 만료", AWAITING_VEHICLE: "차량 응답 대기",
};

const CAMERA_NAMES: Record<string, string> = {
  CAM_FRONT: "전방", CAM_FRONT_LEFT: "전방 좌측", CAM_FRONT_RIGHT: "전방 우측",
  CAM_BACK: "후방", CAM_BACK_LEFT: "후방 좌측", CAM_BACK_RIGHT: "후방 우측",
};

function VehicleGlyph() {
  return <svg viewBox="0 0 64 104" fill="none" aria-hidden="true"><rect x="14" y="9" width="36" height="86" rx="14" fill="currentColor" fillOpacity=".08" stroke="currentColor" strokeWidth="1.5" /><path d="M19 32Q32 25 45 32L42 44H22Z M22 67H42L45 79Q32 84 19 79Z" fill="currentColor" fillOpacity=".2" stroke="currentColor" /><path d="M19 48V64M45 48V64M14 27H9M50 27H55M21 14H27M37 14H43" stroke="currentColor" strokeWidth="2" strokeLinecap="round" /><rect x="10" y="24" width="3" height="14" rx="1.5" fill="currentColor" /><rect x="51" y="24" width="3" height="14" rx="1.5" fill="currentColor" /><rect x="10" y="72" width="3" height="14" rx="1.5" fill="currentColor" /><rect x="51" y="72" width="3" height="14" rx="1.5" fill="currentColor" /></svg>;
}

const captureClock = new Intl.DateTimeFormat("en-GB", {
  hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3,
});

const CAMERA_ANGLES: Record<string, number> = {
  CAM_FRONT: 0, CAM_FRONT_LEFT: -55, CAM_FRONT_RIGHT: 55,
  CAM_BACK: 180, CAM_BACK_LEFT: -125, CAM_BACK_RIGHT: 125,
};

function CameraDirection({ camera }: { camera: string }) {
  return <div className="lc-rig" aria-hidden="true">
    <span style={{ transform: `rotate(${CAMERA_ANGLES[camera] ?? 0}deg)` }} /><VehicleGlyph />
  </div>;
}

export function LiveCamera({ vehicle }: { vehicle: string }) {
  const [preferredCamera, setPreferredCamera] = useState("CAM_FRONT");
  const [view, setView] = useState<LiveView | null>(null);
  const [status, setStatus] = useState("시청 대기");
  const [frame, setFrame] = useState<FrameMeasurement | null>(null);
  const [signals, setSignals] = useState<LiveSignals>({});
  const viewerId = view?.id;

  useEffect(() => {
    if (!viewerId) return;
    const source = new EventSource(`/api/live/views/${viewerId}/signals/stream`);
    source.addEventListener("route_changed", event => {
      const route = JSON.parse(event.data);
      const active = current.current;
      if (!active || active.id !== viewerId || active.stream !== route.stream ||
          active.route !== "peer" || receiver.current?.route !== "peer") return;
      const next: LiveView = { ...active, route: "mediamtx", whep_url: route.whep_url, ice_servers: undefined };
      current.current = next;
      setView(next);
      connect(next, true);
    });
    source.addEventListener("snapshot", event => setSignals(JSON.parse(event.data)));
    source.addEventListener("samples", event => {
      const changes: LiveSignals = JSON.parse(event.data);
      if (Object.keys(changes).length) setSignals(previous => mergeSignals(previous, changes));
    });
    source.onerror = () => setSignals({});
    return () => { source.close(); setSignals({}); };
  }, [viewerId]);
  const [pictureAgeMs, setPictureAgeMs] = useState(0);
  const [firstMs, setFirstMs] = useState<number | null>(null);
  const [remaining, setRemaining] = useState(600);
  const [busy, setBusy] = useState(false);
  const [saveSeconds, setSaveSeconds] = useState(30);
  const [saving, setSaving] = useState(false);
  const [saved, setSaved] = useState<SavedInterval[]>([]);
  const savedRef = useRef<SavedInterval[]>([]);
  const video = useRef<HTMLVideoElement>(null);
  const current = useRef<LiveView | null>(null);
  const receiver = useRef<LiveReceiver | null>(null);
  const pendingRelay = useRef<LiveReceiver | null>(null);
  const latestFrame = useRef<FrameMeasurement | null>(null);
  const requestedAt = useRef(0);
  const retryAt = useRef(0);
  const laggingSince = useRef<number | null>(null);
  const closed = useRef(false);
  const metrics = useRef({ count: 0, maxGapMs: 0 });
  const terminalError = useRef(false);
  const mutationVersion = useRef(0);
  const desiredMutation = useRef<{ camera: string; renew: boolean } | null>(null);

  function updateSaved(values: SavedInterval[]) {
    savedRef.current = values;
    setSaved(values);
    sessionStorage.setItem(`fleet-saved-${vehicle}`, JSON.stringify(values));
  }

  async function submitSaved(entry: SavedInterval) {
    const response = await fetch(`/api/live/views/${entry.viewer}/exports${entry.retry_command_id ? `/${entry.request_id}/retry` : ""}`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(entry.retry_command_id ? { command_id: entry.retry_command_id } : { request_id: entry.request_id, mode: entry.mode, camera: entry.camera,
        start_us: entry.start_us, end_us: entry.end_us, previous_request_id: entry.previous_request_id }),
    });
    if (!response.ok && response.status >= 500) throw new Error(`저장 요청 재시도 대기 (${response.status})`);
    const update = response.ok ? { acknowledged: true } : { acknowledged: true, state: "REJECTED", error: `저장 요청 실패 (${response.status})` };
    if (!closed.current) updateSaved(savedRef.current.map((old) => old.request_id === entry.request_id ? { ...old, ...update } : old));
  }

  async function retrySave(item: SavedInterval) {
    const entry = { ...item, state: "REQUESTED", error: undefined, acknowledged: false, retry_command_id: crypto.randomUUID() };
    updateSaved(savedRef.current.map((old) => old.request_id === entry.request_id ? entry : old));
    try { await submitSaved(entry); }
    catch (error) { setStatus(String(error)); }
  }

  async function requestAgain(item: SavedInterval) {
    const entry: SavedInterval = { request_id: crypto.randomUUID(), viewer: item.viewer, mode: item.mode,
      camera: item.camera, start_us: item.start_us, end_us: item.end_us, previous_request_id: item.request_id,
      state: "REQUESTED", acknowledged: false };
    updateSaved([...savedRef.current, entry]);
    try { await submitSaved(entry); }
    catch (error) { setStatus(String(error)); }
  }

  async function save(mode: "video" | "analysis") {
    const value = current.current;
    const shown = latestFrame.current;
    if (!value || !shown || saving || !Number.isFinite(saveSeconds) || saveSeconds < 1 || saveSeconds > 60) return;
    const request_id = crypto.randomUUID();
    const end_us = shown.captureUs + 1;
    const entry: SavedInterval = { request_id, viewer: value.id, mode, state: "REQUESTED", camera: value.camera,
      start_us: Math.max(0, end_us - Math.round(saveSeconds * 1_000_000)), end_us, acknowledged: false };
    setSaving(true);
    // Persist the identity before sending: a lost HTTP reply must not create a
    // second export or leave an accepted vehicle request invisible to the user.
    updateSaved([...savedRef.current, entry]);
    try {
      await submitSaved(entry);
    } catch (error) { setStatus(String(error)); }
    finally { setSaving(false); }
  }

  function cancelRelay() {
    pendingRelay.current?.close();
    pendingRelay.current = null;
  }

  function connect(value: LiveView, handover = false) {
    if (!video.current || value.ended) return;
    if (handover && pendingRelay.current) return;
    if (!handover) {
      cancelRelay();
      receiver.current?.close();
      setStatus("연결 중");
    }
    const target = handover ? document.createElement("video") : video.current;
    target.muted = true;
    target.playsInline = true;
    retryAt.current = performance.now();
    laggingSince.current = null;
    const instance = new LiveReceiver(target, value, (measurement) => {
      if (pendingRelay.current === instance && video.current && current.current?.stream === value.stream) {
        const previous = receiver.current;
        instance.attach(video.current);
        receiver.current = instance;
        pendingRelay.current = null;
        previous?.close();
        void liveRequest(`/${value.id}`, "PATCH", {
          frame_received: true, frame_stream: value.stream, frame_route: "mediamtx",
        }).catch(() => {}); // The heartbeat repeats this receipt.
      }
      if (receiver.current !== instance || current.current?.stream !== value.stream) return;
      latestFrame.current = measurement;
      if (metrics.current.count === 0) {
        setFirstMs(measurement.requestElapsedMs);
        void liveRequest(`/${value.id}`, "PATCH", { frame_received: true, frame_stream: value.stream }).then((next) => {
          if (current.current?.id === next.id && current.current?.stream === value.stream &&
              (current.current.route !== "mediamtx" || next.route !== "peer") &&
              (next.mutation_version ?? 0) >= mutationVersion.current) { current.current = next; setView(next); }
        }).catch(() => {});
      }
      metrics.current.count++;
      metrics.current.maxGapMs = Math.max(metrics.current.maxGapMs, measurement.gapMs);
      setFrame(measurement);
      setPictureAgeMs(measurement.ageMs);
      setStatus(measurement.ageMs > 1000 ? "영상 지연" : "시청 중");
    }, state => { if (receiver.current === instance) setStatus(state); }, requestedAt.current, value.clock_offset_ms ?? 0, () => {
      if (receiver.current === instance) {
        setFrame(null);
        setStatus("프레임 촬영 시각 확인 중");
      }
    });
    if (handover) {
      pendingRelay.current = instance;
      window.setTimeout(() => { if (pendingRelay.current === instance) cancelRelay(); }, 12_000);
    } else receiver.current = instance;
    void instance.start().catch((error) => {
      if (pendingRelay.current === instance) { cancelRelay(); return; }
      if (receiver.current === instance && !closed.current) {
        terminalError.current = error instanceof UnsupportedLiveCodec;
        instance.close();
        setStatus(String(error.message));
      }
    });
  }

  async function begin() {
    setBusy(true);
    requestedAt.current = performance.now();
    terminalError.current = false;
    metrics.current = { count: 0, maxGapMs: 0 };
    latestFrame.current = null;
    setFirstMs(null);
    setFrame(null);
    try {
      const value = await liveRequest("", "POST", { vehicle, camera: preferredCamera });
      if (closed.current) { void liveRequest(`/${value.id}`, "DELETE"); return; }
      mutationVersion.current = value.mutation_version ?? 0;
      desiredMutation.current = { camera: value.camera, renew: false };
      current.current = value;
      setView(value);
      connect(value);
    } catch (error) { setStatus(String(error)); }
    finally { setBusy(false); }
  }

  async function stop(reason = "시청 종료") {
    cancelRelay();
    receiver.current?.close();
    receiver.current = null;
    const old = current.current;
    current.current = null;
    setView(null);
    setFrame(null);
    latestFrame.current = null;
    setPictureAgeMs(0);
    setFirstMs(null);
    if (video.current) video.current.srcObject = null;
    setStatus(reason);
    if (old) await liveRequest(`/${old.id}`, "DELETE").catch(() => {});
  }

  async function change(camera?: string, renew = false) {
    const old = current.current;
    if (!old) return;
    const changeStarted = performance.now();
    const revision = ++mutationVersion.current;
    const intent = { camera: camera ?? desiredMutation.current?.camera ?? old.camera,
      renew: renew || desiredMutation.current?.renew || false };
    desiredMutation.current = intent;
    try {
      // Every revision carries the full pending intent: a renewal cannot cancel
      // an in-flight camera selection (nor can a selection cancel a renewal).
      const value = await liveRequest(`/${old.id}`, "PATCH", { ...intent, mutation_version: revision });
      if (current.current?.id !== value.id || revision !== mutationVersion.current) return;
      desiredMutation.current = { camera: value.camera, renew: false };
      current.current = value;
      setView(value);
      if (old.stream !== value.stream) {
        requestedAt.current = changeStarted;
        metrics.current = { count: 0, maxGapMs: 0 };
        latestFrame.current = null;
        setFrame(null);
        setFirstMs(null);
        connect(value);
      }
    } catch (error) { if (revision === mutationVersion.current) setStatus(String(error)); }
  }

  useEffect(() => {
    closed.current = false;
    try {
      const restored = JSON.parse(sessionStorage.getItem(`fleet-saved-${vehicle}`) || "[]");
      if (Array.isArray(restored)) updateSaved(restored);
    } catch { /* A corrupted local display cache cannot authorize a request. */ }
    let polling = false;
    const pollSaves = setInterval(async () => {
      if (polling) return;
      polling = true;
      try {
        for (const item of [...savedRef.current]) {
          if (["COMPLETED", "FAILED", "EXPIRED"].includes(item.state)) continue;
          if (item.state === "REJECTED" && (!["INCIDENT_CAPACITY", "CONTEXT_CAPACITY", "METADATA_CAPACITY"].includes(item.reason_code || "") || item.retained_now === false)) continue;
          try {
            if (item.acknowledged === false) { await submitSaved(item); continue; }
            const response = await fetch(`/api/live/views/${item.viewer}/exports/${item.request_id}`);
            if (!response.ok) continue;
            const result = await response.json();
            if (!closed.current) updateSaved(savedRef.current.map((old) => old.request_id === item.request_id ? { ...old, ...result } : old));
          } catch { /* The durable vehicle request survives a disconnected tab. */ }
        }
      } finally { polling = false; }
    }, 2000);
    const release = () => {
      cancelRelay();
      receiver.current?.close();
      if (current.current) void fetch(`/api/live/views/${current.current.id}`, { method: "DELETE", keepalive: true });
      current.current = null;
    };
    const beat = setInterval(() => {
      const value = current.current;
      if (!value) return;
      void liveRequest(`/${value.id}`, "PATCH", { frame_received: latestFrame.current !== null, frame_stream: value.stream, frame_route: latestFrame.current?.path === "MediaMTX" ? "mediamtx" : "peer" }).then((next) => {
        if (current.current?.id !== next.id || current.current?.stream !== value.stream || (next.mutation_version ?? 0) < mutationVersion.current) return;
        if (next.ended) {
          void stop(next.ended === "START_TIMEOUT" ? "30초 동안 연결되지 않아 요청이 취소됐습니다. 다시 요청해 주세요." : "시청 세션이 종료됐습니다.");
          return;
        }
        if (current.current.route === "mediamtx" && next.route === "peer") return;
        current.current = next;
        setView(next);
        if (next.edge?.source_ended) {
          cancelRelay();
          receiver.current?.close();
          setStatus("주행 구간 종료");
        } else if (next.route === "mediamtx" && receiver.current?.route === "peer") {
          connect(next, true);
        }
      }).catch(() => setStatus("관제 연결 확인 중"));
    }, 5000);
    const timer = setInterval(() => {
      const value = current.current;
      if (!value) return;
      const serverNow = Date.now() + (value.clock_offset_ms ?? 0);
      if (value.first_frame_ms === null && value.connect_until_ms <= serverNow) {
        void stop("30초 동안 연결되지 않아 요청이 취소됐습니다. 다시 요청해 주세요.");
        return;
      }
      const seconds = Math.max(0, Math.ceil((value.expires_ms - serverNow) / 1000));
      setRemaining(seconds);
      if (!seconds) { void stop(); return; }
      if (terminalError.current || pendingRelay.current) return;
      const now = performance.now();
      const age = latestFrame.current ? latestFrame.current.ageMs + now - latestFrame.current.shownMs : 0;
      if (latestFrame.current) setPictureAgeMs(age);
      // Some browser decoders keep a large playout backlog after packet loss
      // even when fresh packets arrive again. Reconnect to a current keyframe
      // after sustained delay instead of displaying an indefinitely old feed.
      // Reserve half the 1s freshness target for the next low-fps frame and UI
      // sampling. Detect a persistent decoder backlog before it consumes that
      // margin; a single inter-frame gap alone does not force a reconnect.
      // A slow simulator's clock offset cannot be fixed by reconnecting.
      // Missing frames have their own timeout below.
      const backlog = (latestFrame.current?.capturedWallUs != null || value.edge?.source_clock !== "simulation") &&
        ((latestFrame.current?.ageMs ?? 0) > 500 || age > 1000);
      laggingSince.current = backlog ? (laggingSince.current ?? now) : null;
      const last = latestFrame.current?.shownMs ?? retryAt.current;
      if (now - last > 1000 && !value.edge?.source_ended) setStatus("화면 갱신 지연");
      // Replacing a connected peer discards its RTCP history mid-probe.
      // Allow the shared camera to switch first, while keeping the original
      // retry deadlines for a failed transport or a single viewer.
      const checkingUplink = value.route === "peer" && value.shared_camera && receiver.current?.connected;
      const delayed = laggingSince.current !== null && now - laggingSince.current >= (checkingUplink ? 6000 : 1000);
      // aiortc answers a fresh offer on a new connection after a network change.
      // Leave time to gather TURN candidates at both ends before retrying.
      const starting = value.route === "peer" && (!latestFrame.current || last < retryAt.current);
      const retryMs = starting ? 15_000 : checkingUplink ? 6000 : 3000;
      if ((now - Math.max(last, retryAt.current) > retryMs || (delayed && now - retryAt.current > retryMs))
        && !value.edge?.source_ended) {
        connect(value, value.route === "mediamtx" && receiver.current?.route === "peer");
      }
    }, 500);
    window.addEventListener("pagehide", release);
    return () => {
      closed.current = true;
      clearInterval(beat);
      clearInterval(timer);
      clearInterval(pollSaves);
      window.removeEventListener("pagehide", release);
      release();
    };
  }, [vehicle]);

  const camera = view?.camera ?? preferredCamera;
  const cameras = view?.cameras ?? Object.keys(CAMERA_NAMES);
  const sourceEnded = Boolean(view?.edge?.source_ended);
  const hasPicture = Boolean(view && firstMs !== null && !sourceEnded);
  const fresh = hasPicture && frame !== null && pictureAgeMs <= 1000;
  const cameraName = CAMERA_NAMES[camera] ?? camera;
  const captureTime = frame ? captureClock.format((frame.capturedWallUs ?? frame.captureUs) / 1000) : "—";
  const validRange = Number.isFinite(saveSeconds) && saveSeconds >= 1 && saveSeconds <= 60;
  const canSave = Boolean(view && frame && !saving && validRange);
  const duration = `${Math.floor(remaining / 60).toString().padStart(2, "0")}:${(remaining % 60).toString().padStart(2, "0")}`;

  function chooseCamera(value: string) {
    setPreferredCamera(value);
    if (view) void change(value);
  }

  return <section className="live-camera lc-live-workspace" aria-label="차량 라이브">
    <div className="lc-desk">
      <aside className="lc-camera-rail" aria-label="카메라 방향">
        <header className="lc-module-head"><h2>카메라 방향</h2><span className="lc-window-label">{cameras.length}개</span></header>
        <CameraDirection camera={camera} />
        <div className="lc-channel-list">
          {cameras.map(name => <button key={name} type="button" aria-label={`${CAMERA_NAMES[name] ?? name} 카메라`}
            aria-pressed={name === camera} onClick={() => chooseCamera(name)}>
            <span className="lc-channel-arrow" style={{ transform: `rotate(${CAMERA_ANGLES[name] ?? 0}deg)` }} aria-hidden="true">↑</span>
            <span>{CAMERA_NAMES[name] ?? name}</span>
          </button>)}
        </div>
      </aside>
      <header className="lc-desk-head">
        <div className="lc-identity">
          <CameraDirection camera={camera} />
          <div><p>라이브 관제 <span aria-hidden="true">/</span> 차량 상세</p><h1>{vehicle}</h1></div>
        </div>
        <div className="lc-session-actions">
          {view && <span className="lc-session-clock">세션 잔여 <b>{duration}</b></span>}
          {view && remaining <= 60 && <button className="lc-secondary" onClick={() => void change(undefined, true)}>10분 연장</button>}
          {!view ? <button className="lc-primary lc-start" disabled={busy} onClick={() => void begin()}>{busy ? "연결 요청 중…" : "라이브 시작"}</button>
            : <button className="lc-secondary lc-stop" onClick={() => void stop()}>시청 종료</button>}
        </div>
      </header>

      <div className="lc-desk-grid">
        <section className="lc-monitor" aria-label="라이브 영상">
          <header className="lc-module-head">
            <h2><span className="lc-camera-icon" aria-hidden="true" />카메라 영상</h2>
            <select aria-label="카메라 선택" value={camera} onChange={(e) => chooseCamera(e.target.value)}>
              {cameras.map(name => <option key={name} value={name}>{CAMERA_NAMES[name] ?? name}</option>)}
            </select>
          </header>
          <div className={`live-picture ${hasPicture ? "has-picture" : ""}`}>
            <video ref={video} autoPlay muted playsInline aria-label={`${cameraName} 실시간 영상`} onClick={() => void video.current?.play()}
              onResize={(event) => { const v = event.currentTarget; v.style.height = `${100 * v.videoHeight / Math.max(1, v.videoHeight - 16)}%`; }}
              onLoadedMetadata={(event) => { const v = event.currentTarget; v.style.height = `${100 * v.videoHeight / Math.max(1, v.videoHeight - 16)}%`; }} />
            {!hasPicture && <div className="lc-video-empty">
              <div className="lc-viewfinder"><span /><VehicleGlyph /><span /></div>
              <h3>{sourceEnded ? "주행 종료" : view || busy ? "카메라 연결 중" : "카메라 대기 중"}</h3>
              <p>{sourceEnded ? "다음 주행에서 다시 연결할 수 있습니다." : view || busy ? "첫 프레임을 기다리고 있습니다." : "라이브 시작을 누르면 선택한 카메라 영상이 표시됩니다."}</p>
            </div>}
            <span className={`lc-video-badge ${fresh ? "is-live" : ""}`}><span className="lc-dot" />{fresh ? "LIVE" : hasPicture ? "DELAYED" : "STANDBY"}</span>
            <span className="lc-camera-id">{camera}{frame?.path && ` · ${frame.path}`}</span>
            {hasPicture && <span className="lc-video-clock">촬영 <time>{captureTime}</time></span>}
          </div>
          <div className="lc-feed-foot">
            <span role="status" className="live-status"><span className={`lc-dot ${fresh ? "is-live" : ""}`} />{status}</span>
            <dl aria-label="영상 수신 정보">
              <div><dt>화면 지연</dt><dd>{hasPicture && frame ? `${Math.max(0, Math.round(pictureAgeMs))} ms` : "—"}</dd></div>
              <div><dt>첫 연결</dt><dd>{view && firstMs !== null ? `${(firstMs / 1000).toFixed(2)} 초` : "—"}</dd></div>
            </dl>
          </div>
        </section>

        <section className="lc-telemetry" aria-labelledby="lc-telemetry-heading">
          <header className="lc-module-head">
            <h2 id="lc-telemetry-heading"><span className="lc-wave-icon" aria-hidden="true">∿</span>주행 신호</h2>
            <span className="lc-window-label">최근 5초</span>
          </header>
          <dl className="lc-readings" aria-label="영상 시점 차량 신호" data-capture-us={hasPicture ? frame?.captureUs : undefined}>
            {(Object.keys(signalLabels) as SignalName[]).map(name => {
              const sample = hasPicture && frame ? signalAt(signals[name], frame.captureUs) : undefined;
              const reading = sample ? displayMeasurement(sample) : undefined;
              const ageMs = frame && sample ? Math.ceil((frame.captureUs - sample.sensor_us) / 1000) : null;
              const trace = frame && reading ? signalTrace(signals[name] ?? [], frame.captureUs, reading.unit) : "";
              return <div className="lc-instrument" key={name}>
                <dt>{signalLabels[name]}</dt>
                <dd data-sensor-us={sample?.sensor_us}>
                  <span className="lc-instrument-value">{reading ? <>{reading.value.toFixed(reading.unit === "% 지령" ? 0 : 1)}<em>{reading.unit}</em></> : "—"}</span>
                  <svg className="lc-trace" viewBox="0 0 100 32" preserveAspectRatio="none" aria-hidden="true">
                    {trace && <path d={trace} vectorEffect="non-scaling-stroke" />}
                  </svg>
                  <small>{ageMs === null ? (!hasPicture ? "수신 대기" : frame ? "측정값 없음" : "촬영 시각 미확인")
                    : ageMs === 0 ? "촬영과 동시" : `촬영 ${ageMs} ms 전`}</small>
                </dd>
              </div>;
            })}
          </dl>
        </section>

        <section className="lc-capture" aria-labelledby="lc-capture-heading">
          <header className="lc-module-head"><h2 id="lc-capture-heading"><span className="lc-clip-icon" aria-hidden="true" />관제 구간 저장</h2></header>
          <div className="lc-capture-form">
            <div className="lc-capture-range">
              <label htmlFor={`save-seconds-${vehicle}`}>촬영 시점 이전 구간</label>
              <div className="lc-duration-line">
                <div className="lc-duration-presets" role="group" aria-label="저장 구간 빠른 선택">{[10, 30, 60].map(seconds =>
                  <button key={seconds} aria-pressed={saveSeconds === seconds} onClick={() => setSaveSeconds(seconds)}>{seconds}초</button>)}</div>
                <label className="lc-custom-duration"><input id={`save-seconds-${vehicle}`} aria-label="저장할 초" type="number" min="1" max="60"
                  value={saveSeconds} onChange={e => setSaveSeconds(Number(e.target.value))} />초</label>
              </div>
              <div className="lc-range-ruler" aria-hidden="true"><i style={{ width: `${validRange ? saveSeconds / 60 * 100 : 0}%` }} /></div>
              <div className="lc-range-limits"><span>−60초</span><span>촬영 시점</span></div>
            </div>
            <div className="lc-capture-actions">
              <button className="lc-primary" disabled={!canSave} onClick={() => void save("video")}>영상 구간 저장</button>
              <button className="lc-secondary" disabled={!canSave} onClick={() => void save("analysis")}>분석용 구간 저장</button>
              <p>{!validRange ? "1~60초 사이의 구간을 입력하세요." : !view || !frame ? "영상 수신 후 저장할 수 있습니다." : "분석용 구간에는 센서 기록이 포함됩니다."}</p>
            </div>
          </div>
        </section>

        <section className="lc-history" id="live-saved-requests" aria-label="저장 요청 내역">
          <header className="lc-module-head"><h2>저장 요청 내역</h2><span className="lc-window-label">{saved.length}건</span></header>
          {saved.length === 0 && <p className="lc-history-empty">이 차량의 저장 요청이 없습니다.</p>}
          {saved.length > 0 && <ul className="live-saves" aria-label="구간 저장 요청">
            {saved.map((item) => <li key={item.request_id}>
              <div className="lc-save-title"><strong>{item.mode === "video" ? "영상 구간" : "분석용 구간"}</strong><span className={`lc-save-state ${item.state === "COMPLETED" ? "is-complete" : ""}`}>{SAVE_STATES[item.state] || item.state}</span></div>
              {item.camera && item.start_us != null && item.end_us != null &&
                <span>{CAMERA_NAMES[item.camera] ?? item.camera} · {Math.round((item.end_us - item.start_us) / 1_000_000)}초 구간</span>}
              {item.file_ids && item.file_ids.length > 0 && <span>{item.uploaded_file_ids?.length || 0}/{item.file_ids.length}개 저장</span>}
              {item.partial && item.state !== "REJECTED" && <span>요청 구간 일부만 보관되어 있습니다</span>}
              {item.error && <span className="lc-save-error">{item.reason_code === "INCIDENT_CAPACITY"
                ? "사건 보관 공간 부족 · 기존 사건은 보호됩니다"
                : ["CONTEXT_CAPACITY", "METADATA_CAPACITY"].includes(item.reason_code || "") ? "수집 공간 보호를 위해 새 저장 요청을 거절했습니다"
                : item.reason_code === "NO_RETAINED_RAW" ? "해당 구간의 차량 원본이 남아 있지 않습니다" : item.error}</span>}
              {item.state === "REJECTED" && ["INCIDENT_CAPACITY", "CONTEXT_CAPACITY", "METADATA_CAPACITY"].includes(item.reason_code || "") && <>
                <span>{item.retained_now === false ? "평시 원본도 삭제되어 재요청할 수 없습니다" : "평시 원본은 순환 삭제될 수 있습니다. 공간 확보 후 수동 재요청이 필요합니다"}</span>
                <button className="lc-secondary" disabled={item.retained_now !== true} onClick={() => void requestAgain(item)}>같은 구간 다시 요청</button>
              </>}
              {item.state === "FAILED" && <button className="lc-secondary" onClick={() => void retrySave(item)}>저장 재시도</button>}
            </li>)}
          </ul>}
        </section>
      </div>
    </div>
    <output hidden data-testid="live-metrics" data-first-ms={firstMs ?? ""}
      data-wall-us={frame?.capturedWallUs ?? ""} data-capture-us={frame?.captureUs ?? ""} data-age-ms={frame?.ageMs ?? ""}
      data-frames={metrics.current.count} data-setup={JSON.stringify(frame?.setupMs ?? {})}
      data-max-gap-ms={metrics.current.maxGapMs} />
  </section>;
}
