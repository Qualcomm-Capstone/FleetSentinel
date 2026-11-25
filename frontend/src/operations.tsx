import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { AffectedVehicles, OperationsIncidents, type IncidentType } from "./components/OperationsIncidents";
import "./styles/operations.css";

const metrics = [
  ["UNPLANNED_STOP", "비계획 정지"],
  ["ODD_EXITED", "ODD 이탈"],
  ["SENSOR_FAULT", "필수 센서 이상"],
  ["TELEMETRY_STALE", "상태 신호 미수신"],
  ["ACTIVE_MINUTE", "임무 관측 분"],
  ["STATUS_MINUTE", "상태 관측 분"],
] as const;
type Metric = typeof metrics[number][0];
type Counts = Partial<Record<Metric, number>>;
interface Report {
  from: string;
  until: string;
  resolution: "minute" | "hour" | "day";
  totals: Counts;
  trend: { start: string; metrics: Counts }[];
  vehicles: { vehicleId: string; metrics: Counts }[];
}
const number = new Intl.NumberFormat("ko-KR");
const date = new Intl.DateTimeFormat("ko-KR", { timeZone: "UTC", month: "numeric", day: "numeric" });
const timestamp = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "UTC", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const clock = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "UTC", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const periods = [
  ["HOURS_1", "최근 1시간"],
  ["HOURS_24", "최근 24시간"],
  ["DAYS_7", "최근 7일"],
  ["DAYS_30", "최근 30일"],
  ["DAYS_365", "최근 365일"],
] as const;
const resolutionLabels = { minute: "분별", hour: "시간별", day: "일별" } as const;
const format = (value: number) => number.format(value);
const incidentMetrics = metrics.slice(0, 4);
const colors = ["#ffb373", "#a8b8ff", "#f68eac", "#6ed8d9", "#91dca4", "#66b9ee"];
const incidents = (counts: Counts) => incidentMetrics.reduce((sum, [key]) => sum + (counts[key] ?? 0), 0);

function TrendPanel({ report, metric, period }: { report: Report; metric: Metric | null; period: string }) {
  const [selection, setSelection] = useState<number | null>(null);
  const points = report.trend;
  const series = metric === null ? incidentMetrics : metrics.filter(([key]) => key === metric);
  const value = (counts: Counts) => metric === null ? incidents(counts) : counts[metric] ?? 0;
  const hasData = metric === null || !metric.endsWith("_MINUTE") || report.totals.STATUS_MINUTE !== undefined;
  const values = points.map(point => value(point.metrics));
  const peak = Math.max(0, ...values);
  const step = Math.max(1, Math.ceil(peak / 4));
  const ceiling = Math.max(1, Math.ceil(peak / step)) * step;
  const defaultBucket = peak > 0 ? values.indexOf(peak) : Math.max(0, points.length - 2);
  const selected = Math.min(selection ?? defaultBucket, points.length - 1);
  const bucket = points[selected];
  const tick = report.resolution === "day" ? date : timestamp;
  const x = (index: number) => (index + .5) / points.length * 600;
  const y = (count: number) => 150 - count / ceiling * 150;
  const label = metric === null ? "사건 발생 추이" : series[0]?.[1] + " 추이";
  const ticks = Array.from({ length: ceiling / step + 1 }, (_, i) => ceiling - i * step);
  const chartColor = (key: Metric) => colors[metrics.findIndex(([candidate]) => candidate === key)];
  const incidentFilter = metric !== null && !metric.endsWith("_MINUTE") ? metric as IncidentType : undefined;

  return <section className="ops-panel ops-trend">
    <div className="ops-panel-heading"><h2>{label}</h2><p>{resolutionLabels[report.resolution]} · UTC</p></div>
    {bucket && hasData ? <>
      <div className="ops-plot">
        <div className="ops-y-axis" aria-hidden="true">
          {ticks.map(count => <span key={count} style={{ top: `${count === ceiling ? 0 : 100 - count / ceiling * 100}%` }}>{format(count)}</span>)}
        </div>
        <div className="ops-plot-body">
          <svg viewBox="0 0 600 150" preserveAspectRatio="none" role="img" className="ops-selectable-plot"
            onClick={event => {
              const plot = event.currentTarget.getBoundingClientRect();
              const index = Math.floor((event.clientX - plot.left) / plot.width * points.length);
              setSelection(Math.max(0, Math.min(index, points.length - 1)));
            }}
            aria-label={`${label}. 구간 최대 ${format(peak)}`}>
            {ticks.map(count => <line key={count} className="ops-gridline" x1="0" x2="600" y1={y(count)} y2={y(count)} />)}
            <rect className="ops-current-band" x={600 - 600 / points.length} y="0" width={600 / points.length} height="150" />
            {metric === null ? points.map((point, index) => {
              let total = 0;
              return <g key={point.start}>{series.map(([key]) => {
                const count = point.metrics[key] ?? 0;
                if (count === 0) return null;
                total += count;
                const width = Math.max(1, 450 / points.length);
                return <rect key={key} x={x(index) - width / 2} y={y(total)}
                  width={width} height={count / ceiling * 150} fill={chartColor(key)} />;
              })}</g>;
            }) : <>
              <polyline className="ops-series" stroke={chartColor(metric)}
                points={points.map((point, index) => `${x(index)},${y(value(point.metrics))}`).join(" ")} />
              <circle cx={x(selected)} cy={y(value(bucket.metrics))} r="3" fill={chartColor(metric)} />
            </>}
            <line className="ops-cursor" x1={x(selected)} x2={x(selected)} y1="0" y2="150" />
          </svg>
          <input className="ops-scrubber" type="range" min="0" max={Math.max(0, points.length - 1)} value={selected}
            aria-label="추이 구간 선택" aria-valuetext={`${tick.format(new Date(bucket.start))} UTC, ${format(value(bucket.metrics))}`}
            onChange={event => setSelection(Number(event.currentTarget.value))} />
          <div className="ops-axis" aria-hidden="true">
            {[...new Set([0, Math.floor((points.length - 1) / 2), points.length - 1])].map(index =>
              <span key={index}>{date.format(new Date(points[index]!.start))}{report.resolution !== "day"
                ? ` ${clock.format(new Date(points[index]!.start))}` : ""}</span>)}
          </div>
        </div>
      </div>
      <div className="ops-reading" aria-live="polite">
        <strong>{tick.format(new Date(bucket.start))}{selected === points.length - 1 && " · 집계 중"}</strong>
        {series.map(([key, name]) =>
          <span key={key}><i style={{ background: chartColor(key) }} />{name} <b>{format(bucket.metrics[key] ?? 0)}</b></span>)}
      </div>
      {(metric === null || incidentFilter) && <OperationsIncidents
        key={`${bucket.start}:${incidentFilter ?? "all"}`}
        start={bucket.start} period={period} type={incidentFilter} count={value(bucket.metrics)} />}
    </> : <p className="ops-empty">선택한 기간에 표시할 관측 값이 없습니다.</p>}
  </section>;
}

function Operations() {
  const [period, setPeriod] = useState(() => {
    const requested = new URLSearchParams(window.location.search).get("period");
    return periods.find(([value]) => value === requested)?.[0] ?? "DAYS_7";
  });
  const [metric, setMetric] = useState<Metric | null>(null);
  const [inspectVehicle, setInspectVehicle] = useState<string | null>(null);
  const [vehicleFilter, setVehicleFilter] = useState("");
  const [report, setReport] = useState<Report | null>(null);
  const [error, setError] = useState(false);
  const [reload, setReload] = useState(0);

  useEffect(() => {
    const control = new AbortController();
    setReport(null);
    setError(false);
    fetch(`/api/operations?period=${period}`, { signal: control.signal })
      .then(async response => {
        if (!response.ok || !response.headers.get("content-type")?.includes("application/json")) {
          throw new Error("Operations API unavailable");
        }
        const data: Report = await response.json();
        if (!control.signal.aborted) setReport(data);
      })
      .catch(() => { if (!control.signal.aborted) setError(true); });
    return () => control.abort();
  }, [period, reload]);

  const vehicleScore = (counts: Counts) => metric === null ? incidents(counts) : counts[metric] ?? 0;
  const vehicles = report?.vehicles ?? [];
  const ordered = vehicles.filter(vehicle => vehicle.vehicleId.toLowerCase().includes(vehicleFilter.trim().toLowerCase()))
    .sort((a, b) => vehicleScore(b.metrics) - vehicleScore(a.metrics) || a.vehicleId.localeCompare(b.vehicleId));
  const label = metric === null ? "전체 사건" : metrics.find(([key]) => key === metric)?.[1];
  const total = incidents(report?.totals ?? {});
  const affected = vehicles.map(v => ({vehicleId: v.vehicleId, count: incidents(v.metrics)}))
    .filter(v => v.count > 0).sort((a, b) => b.count - a.count || a.vehicleId.localeCompare(b.vehicleId));

  return <main className="ops">
    <header className="ops-nav">
      <a href="/live.html">FleetSentinel</a>
      <nav aria-label="관제 화면">
        <a href="/live.html">실시간 관제</a>
        <a href="/live.html?view=archive">저장 기록</a>
        <a href="/operations.html" aria-current="page">운행 통계</a>
      </nav>
    </header>
    <section className="ops-content">
      <div className="ops-title">
        <div>
          <h1>운행 통계</h1>
          {report && <p>{timestamp.format(new Date(report.from))} ~ {timestamp.format(new Date(report.until))} UTC · 마지막 구간 집계 중</p>}
        </div>
        <div className="ops-controls">
          <label>기간<select value={period} onChange={event => {
            const value = periods.find(([key]) => key === event.currentTarget.value)?.[0];
            if (value) setPeriod(value);
          }}>
            {periods.map(([value, label]) => <option value={value} key={value}>{label}</option>)}
          </select></label>
          <button onClick={() => setReload(value => value + 1)}>새로고침</button>
        </div>
      </div>
      {error ? <p className="ops-state" role="alert">운행 통계 API에 연결하지 못했습니다. 연결을 확인하고 새로고침하세요.</p>
        : !report ? <p className="ops-state" role="status">운행 통계를 불러오는 중입니다.</p>
        : !vehicles.length ? <p className="ops-state" role="status">선택한 기간에 집계된 차량 관측이나 경보가 없습니다.</p>
        : <>
          <div className="ops-cards" aria-label="운행 요약 및 지표 선택">
            <button aria-pressed={metric === null} onClick={() => setMetric(null)}><span>전체 사건</span><strong>{format(total)}<small>건</small></strong></button>
            <button aria-haspopup="dialog" className="ops-investigate-card" onClick={() => setInspectVehicle(affected[0]?.vehicleId ?? "")}>
              <span>사건 발생 차량 <i aria-hidden="true">↗</i></span><strong>{format(affected.length)}<small> / {format(vehicles.length)}대</small></strong></button>
            {metrics.slice(4).map(([key, name]) => <button key={key} aria-pressed={metric === key} onClick={() => setMetric(key)}>
              <span>{name}</span><strong>{report.totals.STATUS_MINUTE === undefined ? "—" : format(report.totals[key] ?? 0)}<small> 차량·분</small></strong>
            </button>)}
          </div>
          <div className="ops-detail-grid">
            <TrendPanel key={period} report={report} metric={metric} period={period} />
            <section className="ops-panel ops-breakdown">
              <div className="ops-panel-heading"><h2>사건 유형별 분포</h2></div>
              {incidentMetrics.map(([key, name], index) => {
                const count = report.totals[key] ?? 0;
                const share = total === 0 ? 0 : count / total;
                return <button key={key} aria-pressed={metric === key} onClick={() => setMetric(metric === key ? null : key)}>
                  <span className="ops-breakdown-values"><span>{name}</span><strong>{format(count)}건</strong></span>
                  <span className="ops-share" aria-hidden="true"><i style={{ width: `${share * 100}%`, background: colors[index] }} /></span>
                  <small>전체 사건의 {Math.round(share * 100)}%</small>
                </button>;
              })}
            </section>
          </div>
          <section className="ops-panel">
            <div className="ops-panel-heading ops-fleet-heading">
              <div><h2>차량별 점검</h2><p>선택 기간 전체 · {label} 순 · {format(ordered.length)}대</p></div>
              <label>차량 검색<input type="search" value={vehicleFilter} placeholder="차량 ID"
                onChange={event => setVehicleFilter(event.target.value)} /></label>
            </div>
            <div className="ops-table-wrap">
              <table>
                <thead><tr><th scope="col">차량</th><th scope="col" aria-sort={metric === null ? "descending" : undefined}>전체 사건</th>{metrics.map(([key, name]) =>
                  <th key={key} scope="col" aria-sort={metric === key ? "descending" : undefined}>{name}</th>)}</tr></thead>
                <tbody>{ordered.map(vehicle => <tr key={vehicle.vehicleId}>
                  <th scope="row">{incidents(vehicle.metrics) > 0 ? <button className="ops-asset-link" aria-haspopup="dialog"
                    onClick={() => setInspectVehicle(vehicle.vehicleId)}>{vehicle.vehicleId} ↗</button> : <a href={`/live.html?view=archive&vehicle=${encodeURIComponent(vehicle.vehicleId)}`}>{vehicle.vehicleId}</a>}</th>
                  <td className="ops-count">{format(incidents(vehicle.metrics))}</td>
                  {metrics.map(([key]) => <td key={key}>{key.endsWith("_MINUTE") && vehicle.metrics.STATUS_MINUTE === undefined
                    ? "—" : format(vehicle.metrics[key] ?? 0)}</td>)}
                </tr>)}</tbody>
              </table>
              {ordered.length === 0 && <p className="ops-empty">검색 조건에 맞는 차량이 없습니다.</p>}
            </div>
            <p className="ops-footnote">관측 분은 해당 상태 신호가 한 번 이상 수신된 차량·분의 합계입니다. 경보는 사건 시작을 세며, 발생 시각에 집계합니다.</p>
          </section>
          {inspectVehicle !== null && <AffectedVehicles vehicles={affected} initial={inspectVehicle}
            start={report.from} until={report.until} period={period} onClose={() => setInspectVehicle(null)} />}
        </>}
    </section>
  </main>;
}

createRoot(document.getElementById("root")!).render(<Operations />);
