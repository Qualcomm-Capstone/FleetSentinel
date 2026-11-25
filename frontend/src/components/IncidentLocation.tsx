import { lazy, Suspense } from "react";
import { regionName } from "../lib/fleetMap";

export interface Position { timeMs: number; lat: number; lon: number; region: string }
const GeographicMap = lazy(() => import("./IncidentStreetMap"));

// ENU ground plan from exploration/webots/worlds/fleet_sensors.wbt, in metres.
function testTrackPoint(p: Position) {
  const referenceLat = 37.5665;
  const radians = Math.PI / 180;
  const east = (p.lon - 126.9780) * radians * 6378137 * Math.cos(referenceLat * radians);
  const north = (p.lat - referenceLat) * radians * 6378137;
  return [east, -north] as const;
}

function TestTrackMap({ position, trail }: { position: Position; trail: Position[] }) {
  const [x, y] = testTrackPoint(position);
  const path = trail.map((p, i) => {
    const [east, south] = testTrackPoint(p);
    return `${i === 0 || p.timeMs - trail[i - 1]!.timeMs > 1500 ? "M" : "L"}${east} ${south}`;
  }).join(" ");
  return <svg className="ops-track-map" viewBox={`${x - 63} ${y - 23} 126 46`} role="img"
    aria-label="Webots 시험로 평면도, 사건 위치와 직전 위치 기록">
    <rect x="-30" y="-50" width="240" height="100" fill="#233c39" />
    {Array.from({length: 7}, (_, i) => [-15, 15].map(n =>
      <rect key={i + ":" + n} x={10 + 25 * i} y={n - 4} width="10" height="8" rx=".3" fill="#475753" stroke="#6c7874" strokeWidth=".25" />))}
    <rect x="-30" y="-6" width="240" height="12" fill="#2b3441" stroke="#8f9ba3" strokeWidth=".35" />
    <path d="M -22 0 H 198" stroke="#beb89e" strokeWidth=".24" strokeDasharray="4 4" />
    <path d={path} fill="none" stroke="#65e1ce" strokeWidth="1" strokeLinejoin="round" strokeLinecap="round" />
    <circle cx={x} cy={y} r="4" fill="#ffb57c" fillOpacity=".2" />
    <circle cx={x} cy={y} r="1.5" fill="#ffb57c" stroke="#16232f" strokeWidth=".65" />
    <g transform={`translate(${x - 58} ${y + 18})`} fill="#e8efeb" fontSize="2.2">
      <path d="M 0 -1 v1 h10 v-1" fill="none" stroke="currentColor" strokeWidth=".3" />
      <text x="5" y="-2" textAnchor="middle">10 m</text>
    </g>
    <text x={x + 56} y={y - 17} fill="#e8efeb" fontSize="2.8">↑ N</text>
  </svg>;
}

export function IncidentLocation({ location, trail, eventTime, fromAlert, stale }: {
  location: Position | null; trail: Position[]; eventTime: number; fromAlert: boolean; stale: boolean;
}) {
  if (!location) return <section className="ops-location"><h3>발생 위치</h3><p>경보에 좌표가 없고, 사건 직전 20초 동안 같은 운행에서 확인된 위치 기록이 없습니다.</p></section>;
  const track = ["webots:fleet_sensors", "webots:ops-odd-test"].includes(location.region);
  const delay = (eventTime - location.timeMs) / 1000;
  const source = fromAlert ? "경보에 기록된 위치" : delay === 0 ? (stale ? "미수신 전 마지막 상태 신호 위치" : "사건 시각의 위치 신호") : `사건 ${delay.toLocaleString("ko-KR", {maximumFractionDigits: 3})}초 전 마지막 위치`;
  return <section className="ops-location">
    <header><div><h3>발생 위치</h3><strong>{location.region === "webots:ops-odd-test" ? "Webots · ODD 이탈 시험 구역" : regionName(location.region)}</strong></div>
      <span>{track ? "시험로 평면도" : "도로 지도"}</span></header>
    {track ? <TestTrackMap position={location} trail={trail} /> : <Suspense fallback={<p>지도를 불러오는 중입니다.</p>}>
      <GeographicMap position={location} trail={trail} /></Suspense>}
    <div className="ops-location-key"><span>{source}</span>{trail.length > 1 && <span>직전 20초 위치 기록</span>}</div>
    <div className="ops-coordinates"><span>WGS84</span> {location.lat.toFixed(6)}, {location.lon.toFixed(6)}</div>
  </section>;
}
