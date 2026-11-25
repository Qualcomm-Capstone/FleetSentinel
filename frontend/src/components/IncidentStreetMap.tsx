import { useEffect, useRef, useState } from "react";
import maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import type { Position } from "./IncidentLocation";

export default function IncidentStreetMap({ position, trail }: { position: Position; trail: Position[] }) {
  const container = useRef<HTMLDivElement>(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    if (!container.current) return;
    let map: maplibregl.Map;
    try {
      map = new maplibregl.Map({ container: container.current, center: [position.lon, position.lat], zoom: 17,
        style: "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json", scrollZoom: false });
    } catch { setFailed(true); return; }
    map.on("error", () => setFailed(true));
    map.on("load", () => {
      setFailed(false);
      const lines: number[][][] = [];
      trail.forEach((p, index) => {
        if (!index || p.timeMs - trail[index - 1]!.timeMs > 1500) lines.push([]);
        lines[lines.length - 1]!.push([p.lon, p.lat]);
      });
      map.addSource("approach", {type: "geojson", data: {type: "MultiLineString", coordinates: lines.filter(line => line.length > 1)}});
      map.addLayer({id: "trail", type: "line", source: "approach", paint: {"line-color": "#65e1ce", "line-width": 3}});
      const bounds = new maplibregl.LngLatBounds([position.lon, position.lat], [position.lon, position.lat]);
      trail.forEach(p => bounds.extend([p.lon, p.lat]));
      map.fitBounds(bounds, {maxZoom: 17, padding: 28, duration: 0});
    });
    new maplibregl.Marker({color: "#ffb57c"}).setLngLat([position.lon, position.lat]).addTo(map);
    map.addControl(new maplibregl.NavigationControl({ showCompass: false }));
    return () => map.remove();
  }, [position, trail]);
  return <><div className="ops-street-map" aria-label="사건 위치 지도" ref={container} />{failed && <p>지도 배경을 표시할 수 없습니다. 아래 좌표를 확인하세요.</p>}</>;
}
