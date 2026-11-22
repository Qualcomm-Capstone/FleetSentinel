import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { SensorViewer } from "./components/SensorViewer";
import "./styles/replay.css";

type Capture = {
  simulation_seconds: number;
  capture_wall_seconds: number;
  realtime_factor: number;
  segments: { file: string; start_us: number }[];
};

function Replay() {
  const requested = new URLSearchParams(location.search).get("scene");
  const legacy = requested && /^scene-\d{4}$/.test(requested) ? requested : null;
  const [capture, setCapture] = useState<Capture | null>(null);
  const [segment, setSegment] = useState(0);
  const [error, setError] = useState("");
  useEffect(() => {
    if (legacy) return;
    const controller = new AbortController();
    fetch("/rrd/webots/manifest.json", { signal: controller.signal })
      .then(async (response) => {
        if (!response.ok) throw new Error("Webots 기록이 없습니다. make simulator-viewer로 기록을 준비하세요.");
        const data = await response.json();
        if (data.source !== "webots" || !Array.isArray(data.segments) || !data.segments.length ||
            !data.segments.every((s: {file: string}) => /^[a-f0-9]{32}\/[a-f0-9]{32}\.rrd$/.test(s.file))) {
          throw new Error("Webots 기록 목록이 올바르지 않습니다.");
        }
        setCapture(data);
      }).catch((reason) => { if (!controller.signal.aborted) setError(String(reason.message)); });
    return () => controller.abort();
  }, [legacy]);
  return <main>
    <header>
      <h1>FleetSentinel · {legacy ?? "Webots 센서 기록"}</h1>
      <p>{legacy ? "nuScenes 기록 데이터" : "Webots · 카메라 6대 / 32채널 LiDAR / Radar 5대 / 차량 신호"}</p>
      <small>저장된 센서 데이터 재생 · 실차 관측이나 현재 장면이 아닙니다.</small>
      {capture && <p>시뮬레이션 {capture.simulation_seconds}초 · 실제 수집 {capture.capture_wall_seconds}초 · {capture.realtime_factor}배속</p>}
      {capture && <label>기록 구간 <select value={segment} onChange={(event) => setSegment(Number(event.target.value))}>
        {capture.segments.map((s, index) => <option value={index} key={s.file}>
          구간 {index + 1} · 시작 {((s.start_us - (capture.segments[0]?.start_us ?? s.start_us)) / 1e6).toFixed(1)}초
        </option>)}
      </select></label>}
      {error && <p role="alert">{error}</p>}
    </header>
    {legacy ? <SensorViewer rrdUrl={`/rrd/${legacy}.rrd`} /> : capture?.segments[segment] &&
      <SensorViewer rrdUrl={`/rrd/webots/${capture.segments[segment]!.file}`} />}
  </main>;
}

createRoot(document.getElementById("root")!).render(<Replay />);
