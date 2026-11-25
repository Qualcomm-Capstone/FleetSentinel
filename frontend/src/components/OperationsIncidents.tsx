import { useEffect, useRef, useState } from "react";

import { IncidentLocation, type Position } from "./IncidentLocation";

const eventLabels = {
  UNPLANNED_STOP: "비계획 정지",
  ODD_EXITED: "ODD 이탈",
  SENSOR_FAULT: "필수 센서 이상",
  TELEMETRY_STALE: "상태 신호 미수신",
} as const;
export type IncidentType = keyof typeof eventLabels;

interface Incident {
  eventId: string;
  vehicleId: string;
  type: IncidentType;
  eventTimeMs: number;
  detectedAtMs: number | null;
  message: string;
  latitude: number | null;
  longitude: number | null;
}

interface IncidentPage {
  items: Incident[];
  hasMore: boolean;
}

interface IncidentDetail {
  incident: Incident;
  measure: "speed_mps" | "sensor_healthy" | "lon";
  fromMs: number;
  untilMs: number;
  location: Position | null;
  trail: Position[];
  samples: { timeMs: number; value: number }[];
}

const minuteFormat = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "UTC", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const seconds = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "UTC", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const eventTimeFormat = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "UTC", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
  fractionalSecondDigits: 3,
});
const measureNames = { speed_mps: "속도 (m/s)", sensor_healthy: "필수 센서 상태", lon: "차량 경도 (°)" };

function useRequest<T>(url: string) {
  const [result, setResult] = useState<T | null>(null);
  const [error, setError] = useState(false);
  const [revision, retry] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    setResult(null);
    setError(false);
    fetch(url, { signal: controller.signal }).then(response => {
      if (!response.ok || !response.headers.get("content-type")?.includes("application/json")) {
        throw new Error("Incident request failed");
      }
      return response.json() as Promise<T>;
    }).then(data => {
      if (!controller.signal.aborted) setResult(data);
    }).catch(() => {
      if (!controller.signal.aborted) setError(true);
    });
    return () => controller.abort();
  }, [url, revision]);

  return { result, error, retry: () => retry(value => value + 1) };
}

function SignalEvidence({ detail }: { detail: IncidentDetail }) {
  const { incident, measure, samples, fromMs, untilMs } = detail;
  const values = samples.map(sample => sample.value);
  const min = measure === "lon" ? Math.min(...values) : 0;
  const max = measure === "sensor_healthy" ? 1 : Math.max(...values, min + (measure === "lon" ? 0.00001 : 1));
  const vertical = (value: number) => 128 - (value - min) / (max - min) * 118;
  const horizontal = (time: number) => (time - fromMs) * 600 / (untilMs - fromMs);
  const intervals = samples.slice(1).map((sample, index) => sample.timeMs - samples[index]!.timeMs)
    .sort((a, b) => a - b);
  const gap = Math.max(1_500, 3 * (intervals[Math.floor(intervals.length / 2)] ?? 0));
  const path = samples.map((sample, index) => {
    const previous = samples[index - 1];
    const move = !previous || sample.timeMs - previous.timeMs > gap;
    return `${move ? "M" : "L"}${horizontal(sample.timeMs)},${vertical(sample.value)}`;
  }).join(" ");
  const eventX = horizontal(incident.eventTimeMs);
  const observed = samples.find(sample => Math.abs(sample.timeMs - incident.eventTimeMs) <= 100);
  const detectedX = incident.detectedAtMs !== null && incident.detectedAtMs >= fromMs && incident.detectedAtMs <= untilMs
    ? horizontal(incident.detectedAtMs) : null;
  const levels = measure === "sensor_healthy" ? [1, 0] : [max, (min + max) / 2, min];

  return <section className="ops-evidence">
    <header><h3>{measureNames[measure]}</h3><span>UTC</span></header>
    {samples.length ? <>
      <div className="ops-evidence-plot">
        <div className="ops-evidence-scale" aria-hidden="true">
          {levels.map(value => <span key={value} style={{ top: `${vertical(value) / 1.38}%` }}>
            {measure === "sensor_healthy" ? (value === 1 ? "정상" : "이상") : value.toFixed(measure === "lon" ? 5 : 1)}
          </span>)}
        </div>
        <div>
          <svg viewBox="0 0 600 138" preserveAspectRatio="none" role="img"
            aria-label={`${measureNames[measure]} 시계열. 사건 기준 시각 ${seconds.format(incident.eventTimeMs)} UTC.`}>
            {levels.map(value => <line key={value} className="ops-gridline" x1="0" x2="600" y1={vertical(value)} y2={vertical(value)} />)}
            {incident.type === "TELEMETRY_STALE" && detectedX !== null && detectedX > eventX &&
              <rect className="ops-gap-band" x={eventX} y="0" width={detectedX - eventX} height="138" />}
            <path className="ops-evidence-signal" d={path} />
            {samples.length === 1 && <circle fill="#79ded4" r="4" cx={horizontal(samples[0]!.timeMs)} cy={vertical(samples[0]!.value)} />}
            <line className="ops-evidence-event" x1={eventX} x2={eventX} y1="0" y2="138" />
            {detectedX !== null && <line className="ops-evidence-decision" x1={detectedX} x2={detectedX} y1="0" y2="138" />}
            {observed && <circle className="ops-evidence-observed" r="4"
              cx={horizontal(observed.timeMs)} cy={vertical(observed.value)} />}
          </svg>
          <div className="ops-axis"><span>{seconds.format(fromMs)}</span><span>{seconds.format(untilMs)}</span></div>
        </div>
      </div>
      <div className="ops-evidence-legend"><span>— 차량 신호</span>
        <span>{incident.type === "TELEMETRY_STALE" ? "┊ 마지막 상태 신호" : "┊ 사건 기준 시각"}</span>
        {detectedX !== null && <span>━ Flink 판정</span>}
      </div>
    </> : <p>이 사건 전후로 저장된 {measureNames[measure]} 신호가 없습니다.</p>}
  </section>;
}

function useDialog() {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const dialog = ref.current;
    dialog?.showModal();
    return () => dialog?.close();
  }, []);
  return ref;
}

function IncidentDialog({ event, onClose }: { event: Incident; onClose: () => void }) {
  const ref = useDialog();
  return <dialog ref={ref} className="ops-incident-dialog" aria-label="사건 상세" onClose={onClose}>
    <header className="ops-incident-title">
      <div><p>{event.vehicleId}</p><h2>{eventLabels[event.type]}</h2></div>
      <form method="dialog"><button>닫기</button></form>
    </header>
    <IncidentEvidence key={event.eventId} event={event} />
  </dialog>;
}

function IncidentEvidence({ event }: { event: Incident }) {
  const { result, error, retry } = useRequest<IncidentDetail>(
    `/api/operations/incidents/detail?${new URLSearchParams({ eventId: event.eventId })}`,
  );
  const incident = result?.incident ?? event;
  return <>
    <dl className="ops-incident-times">
      <div><dt>{incident.type === "TELEMETRY_STALE" ? "마지막 상태 신호" : "사건 기준 시각"}</dt>
        <dd>{eventTimeFormat.format(incident.eventTimeMs)} UTC</dd></div>
      <div><dt>Flink 판정 시각</dt><dd>{incident.detectedAtMs === null ? "저장된 판정 시각 없음" : `${eventTimeFormat.format(incident.detectedAtMs)} UTC`}</dd></div>
    </dl>
    {incident.message && <p className="ops-incident-message">{incident.message}</p>}
    {error ? <p role="alert">차량 신호를 불러오지 못했습니다. <button onClick={retry}>다시 시도</button></p>
      : result ? <>
        <IncidentLocation location={result.location} trail={result.trail} eventTime={incident.eventTimeMs}
          stale={incident.type === "TELEMETRY_STALE"} fromAlert={incident.latitude != null && incident.longitude != null} />
        <SignalEvidence detail={result} />
      </> : <p role="status">차량 신호를 불러오는 중입니다.</p>}
    <footer><a href={`/live.html?view=archive&vehicle=${encodeURIComponent(incident.vehicleId)}`}>차량 저장 기록 열기</a></footer>
  </>;
}

export function OperationsIncidents({ start, period, type, count }: {
  start: string;
  period: string;
  type?: IncidentType;
  count: number;
}) {
  if (count === 0) return <section className="ops-incident-list"><h2>선택 구간의 사건</h2><p>이 구간에는 집계된 사건이 없습니다.</p></section>;
  return <IncidentList start={start} period={period} type={type} count={count} />;
}

function IncidentList({ start, period, type, count }: {
  start: string; period: string; type?: IncidentType; count: number;
}) {
  const [page, setPage] = useState(0);
  const [selected, setSelected] = useState<Incident | null>(null);
  const params = new URLSearchParams({ start, period, page: String(page) });
  if (type) params.set("type", type);
  const { result, error, retry } = useRequest<IncidentPage>(`/api/operations/incidents?${params}`);

  return <section className="ops-incident-list" aria-labelledby="ops-incident-list-title">
    <div className="ops-panel-heading"><div>
      <h2 id="ops-incident-list-title">선택 구간의 사건</h2>
      <p>{minuteFormat.format(new Date(start))} UTC · {type ? eventLabels[type] : "전체 유형"} · {count.toLocaleString("ko-KR")}건</p>
    </div></div>
    {error ? <p role="alert">사건 목록을 불러오지 못했습니다. <button onClick={retry}>다시 시도</button></p>
      : !result ? <p role="status">사건 목록을 불러오는 중입니다.</p>
      : !result.items.length ? <p>이 구간에 열 수 있는 사건 기록이 없습니다. 상세 기록은 최근 14일 동안 보관합니다.</p>
      : <ul>{result.items.map(event => <li key={event.eventId}>
        <button onClick={() => setSelected(event)}>
          <time>{seconds.format(event.eventTimeMs)}</time><strong>{eventLabels[event.type]}</strong>
          <span>{event.vehicleId}</span><span aria-hidden="true">상세 보기 →</span>
        </button>
      </li>)}</ul>}
    {(page > 0 || result?.hasMore) && <nav aria-label="사건 목록 페이지">
      <button disabled={page === 0} onClick={() => setPage(value => value - 1)}>이전</button>
      <span>{page + 1} 페이지</span>
      <button disabled={!result?.hasMore} onClick={() => setPage(value => value + 1)}>다음</button>
    </nav>}
    {selected && <IncidentDialog event={selected} onClose={() => setSelected(null)} />}
  </section>;
}

type Asset = { vehicleId: string; count: number };

export function AffectedVehicles({ vehicles, initial, start, until, period, onClose }: {
  vehicles: Asset[]; initial: string; start: string; until: string; period: string; onClose: () => void;
}) {
  const ref = useDialog();
  const [vehicle, selectVehicle] = useState(initial);
  return <dialog ref={ref} onClose={onClose} aria-labelledby="ops-affected-title" className="ops-incident-dialog ops-investigation">
    <header className="ops-investigation-heading">
      <div><h2 id="ops-affected-title">사건 발생 차량</h2>
        <p>{minuteFormat.format(new Date(start))} – {minuteFormat.format(new Date(until))} UTC</p></div>
      <form method="dialog"><button autoFocus>닫기</button></form>
    </header>
    {vehicles.length ? <>
      <div className="ops-asset-picker"><label htmlFor="ops-asset">조회 차량</label>
        <select id="ops-asset" value={vehicle} onChange={e => selectVehicle(e.target.value)}>
          {vehicles.map(v => <option key={v.vehicleId} value={v.vehicleId}>{v.vehicleId} · {v.count}건</option>)}
        </select><small>전체 {vehicles.length}대</small></div>
      <VehicleEvents key={vehicle} vehicle={vehicle} start={start} period={period} />
    </> : <p>선택한 기간에는 사건이 발생한 차량이 없습니다.</p>}
  </dialog>;
}

function VehicleEvents({ vehicle, start, period }: { vehicle: string; start: string; period: string }) {
  const [page, setPage] = useState(0);
  const [selected, select] = useState<string>();
  const params = new URLSearchParams({vehicleId: vehicle, period, start, page: String(page)});
  const { result, error, retry } = useRequest<IncidentPage>(`/api/operations/incidents?${params}`);
  const current = result?.items.find(i => i.eventId === selected) ?? result?.items[0];
  if (error) return <p role="alert">차량의 사건 이력을 불러오지 못했습니다. <button onClick={retry}>다시 시도</button></p>;
  if (!result) return <p role="status">사건 이력을 불러오는 중입니다.</p>;
  return <div className="ops-investigation-grid">
    <section className="ops-timeline" aria-label="차량 사건 이력">
      <h3>사건 이력</h3>
      <ul>{result.items.map(i => <li key={i.eventId}><button aria-pressed={i.eventId === current?.eventId} onClick={() => select(i.eventId)}>
        <strong>{eventLabels[i.type]}</strong><time dateTime={new Date(i.eventTimeMs).toISOString()}>{eventTimeFormat.format(i.eventTimeMs)} UTC</time>
      </button></li>)}</ul>
      {(page > 0 || result.hasMore) && <nav><button disabled={!page} onClick={() => setPage(page - 1)}>이전</button>
        <span>{page + 1}</span><button disabled={!result.hasMore} onClick={() => setPage(page + 1)}>다음</button></nav>}
    </section>
    {current ? <section className="ops-event-inspector" aria-label="선택한 차량 사건">
      <header><p>{current.vehicleId}</p><h3>{eventLabels[current.type]}</h3></header>
      <IncidentEvidence key={current.eventId} event={current} />
    </section> : <p>이 기간에 조회할 수 있는 상세 기록이 없습니다. 사건 상세 보관 기간은 14일입니다.</p>}
  </div>;
}
