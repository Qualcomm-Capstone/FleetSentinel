function drawOverview({
  chart,
  config,
  live,
  time,
  graph,
  actions,
  inventory,
  w,
  h,
  small,
  pad,
  inner,
  footer,
  bg,
  panel,
  ink,
  sub,
  muted,
  border,
  accent,
  elements,
  add,
  box,
  stroke,
  label,
  glyph,
  button,
  hit,
  edgeDetail,
}) {
  const { active } = inventory;
  const { edges, pairs, overviewEdges, reporting } = graph;
  const { selected, set, traffic, tab } = actions;
  const { recent } = time;
  const workload = active.filter((a) => a.ns === config.namespace);
  const connected = workload.filter((a) => a.edges?.length);
  const hidden = edges.length - overviewEdges.length;
  const shown = selected.connectedOnly ? connected : workload;
  const chosen = overviewEdges.find((e) => e.id === selected.edge);
  const compact = w < 1090,
    portrait = w < 640;
  const top = small ? 183 : 170,
    bottom = footer - 24;
  const width = inner,
    height = bottom - top;
  const { positions, r } = overviewPositions(shown, width, height, portrait, chart, overviewEdges);
  for (const pos of positions.values()) {
    pos.x += pad;
    pos.y += top;
  }
  const leave = () => set({ edge: '' });
  const choose = (e) => set({ edge: chosen === e ? '' : e.id });
  const shortName = (a) =>
    ({
      bridge: 'MQTT Bridge',
      mqtt: a.name,
      jm: 'JobManager',
      proxy: 'flink-validation',
      tm: a.jobNames ? 'TM · ' + a.jobNames : 'TM · ' + short(a.name),
    })[a.role] || nick(a);
  const green = '#4bd8a2';
  // A stable, full-extent canvas. Replacing an edge never reorders the Pods.
  box(pad, 109, inner, small ? 61 : 46, 7, panel, border);
  label(pad + 15, 132, 'TOPOLOGY', small ? 12 : 13, accent, 700);
  const zoom = selected.zoom || 1;
  const zoomBy = (delta) => set({ zoom: Math.max(1, Math.min(2.5, zoom + delta)), pan: null });
  const zoomX = small ? w - pad - 131 : w - pad - 429;
  label(
    pad + (small ? 94 : 112),
    132,
    (w >= 880 ? config.namespace + '  /  ' : '') +
      shown.length +
      ' pods  ·  ' +
      overviewEdges.length +
      ' links',
    small ? 10 : 14,
    sub,
    500,
    'left',
    zoomX - pad - (small ? 100 : 118),
  );
  button('zoom-out', zoomX, small ? 116 : 118, 29, '-', () => zoomBy(-0.25), false, small ? 23 : 28);
  button(
    'fit',
    zoomX + 33,
    small ? 116 : 118,
    56,
    zoom === 1 ? '맞춤' : Math.round(zoom * 100) + '%',
    () => set({ zoom: 1, pan: null }),
    false,
    small ? 23 : 28,
  );
  button('zoom-in', zoomX + 93, small ? 116 : 118, 29, '+', () => zoomBy(0.25), false, small ? 23 : 28);
  if (w >= 1100)
    label(
      zoomX - 18,
      132,
      'TCP   /   최근 60초     ·     수집기 ' + reporting + '개',
      12,
      muted,
      500,
      'right',
    );
  const start = small ? pad + 9 : w - pad - 290,
    ty = small ? 143 : 118;
  button(
    'all',
    start,
    ty,
    small ? 76 : 80,
    '전체 맵',
    () => set({ connectedOnly: false, edge: '', zoom: 1, pan: null }),
    !selected.connectedOnly,
    small ? 22 : 28,
  );
  button(
    'connected',
    start + (small ? 82 : 87),
    ty,
    small ? 94 : 95,
    '통신 파드 ' + connected.length,
    () => set({ connectedOnly: true, edge: '', zoom: 1, pan: null }),
    !!selected.connectedOnly,
    small ? 22 : 28,
  );
  button(
    'list',
    start + (small ? 182 : 189),
    ty,
    small ? 96 : 90,
    '연결 목록',
    () => set({ list: true, page: 0, edge: '' }),
    false,
    small ? 22 : 28,
  );

  const graphStart = elements.length;
  const nameSize = portrait ? 10 : compact ? 12 : 14;
  const nodeTextWidth = portrait ? width * 0.224 : Math.min(155, width * 0.141);
  const textOffset = r * 0.88 + (portrait ? 10 : 15);
  const obstacles = [];
  for (const a of shown) {
    const { x, y } = positions.get(a.uid);
    obstacles.push({ x, y, hw: r + 6, hh: r + 5 });
    obstacles.push({
      x,
      y: y + textOffset,
      hw: Math.min(nodeTextWidth / 2, shortName(a).length * nameSize * 0.32 + 5),
      hh: nameSize * 0.7 + 3,
    });
  }
  const paths = routeEdges({ overviewEdges, positions, portrait, pairs, width, height, h, w, r });
  // Reserve the shortest lanes first. Search along each curve for a clear
  // label position; at high density a selected lane always has full details.
  const badges = [];
  const overlaps = (a, b) => Math.abs(a.x - b.x) < a.hw + b.hw && Math.abs(a.y - b.y) < a.hh + b.hh;
  const ordered = paths.slice().sort((a, b) => a.len - b.len || a.e.id.localeCompare(b.e.id));
  for (const path of ordered) {
    const { e, points } = path;
    const rate = speed(e.rate),
      rtt = latency(e);
    const full = !compact;
    const hw = full ? Math.max(40, Math.max(rate.length, rtt.length) * 2.9 + 6) : portrait ? 22 : 34;
    const hh = full ? 17 : 11;
    let best,
      score = Infinity;
    for (let k = 1; k < points.length - 1; k++) {
      const [x, y] = points[k],
        rect = { x, y, hw: hw + 3, hh: hh + 3 };
      if (x - hw < pad || x + hw > w - pad || y - hh < top - 9 || y + hh > footer - 3) continue;
      if (obstacles.some((o) => overlaps(rect, o))) continue;
      let cost = Math.abs(k / (points.length - 1) - 0.5) * 16;
      for (const other of paths)
        if (other !== path) {
          if (other.points.some(([px, py]) => Math.abs(px - x) < hw + 3 && Math.abs(py - y) < hh + 3))
            cost += 12;
        }
      if (cost < score) {
        best = rect;
        score = cost;
      }
    }
    if (!best) {
      // Keep a label for a crowded link by moving it away from the path
      // and retaining a leader to the exact measured line.
      const [mx, my] = points[Math.floor(points.length / 2)];
      for (let dy = -5; dy <= 5; dy++)
        for (let dx = -5; dx <= 5; dx++) {
          const x = mx + dx * (hw + 4),
            y = my + dy * (hh + 4),
            rect = { x, y, hw: hw + 2, hh: hh + 2 };
          if (
            x - hw < pad ||
            x + hw > w - pad ||
            y - hh < top - 9 ||
            y + hh > footer - 3 ||
            obstacles.some((o) => overlaps(rect, o))
          )
            continue;
          const cost = Math.hypot(x - mx, y - my);
          if (cost < score) {
            best = rect;
            score = cost;
          }
        }
      if (!best) continue;
      stroke(
        [
          [mx, my],
          [best.x, best.y],
        ],
        muted,
        1,
        [2, 3],
        2,
      );
    }
    obstacles.push(best);
    badges.push({ ...best, e, hw, hh, rate, rtt, full });
  }
  const animate = !globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
  for (const { e, points } of paths.sort((a, b) => Number(a.e === chosen) - Number(b.e === chosen))) {
    const on = e === chosen,
      dim = chosen && !on;
    const line = dim ? '#374052' : e.rpc ? (on ? '#d3f0ff' : rpcColor) : on ? '#ffd28f' : '#d57c42';
    const weight = 1 + Math.min(3, Math.log10(1 + e.rate) * 0.48);
    stroke(points, bg, weight + 3, null, 1);
    stroke(points, line, weight, e.dash, 1);
    const [x, y] = points.at(-1),
      [px, py] = points.at(-2),
      angle = Math.atan2(y - py, x - px);
    const arrow = [-0.49, 0.49].map((t) => [x - 8 * Math.cos(angle + t), y - 8 * Math.sin(angle + t)]);
    add('polygon', { points: [[x, y], ...arrow] }, { fill: line }, 2);
    add('polyline', { points }, { fill: null, stroke: 'rgba(0,0,0,0)', lineWidth: 12 }, 9, {
      name: 'edge-' + e.id,
      silent: false,
      cursor: 'pointer',
      onclick: () => choose(e),
    });
    if (animate && !dim && recent(e.seen, 20)) {
      // One moving pulse follows the direction carrying more bytes. TCP
      // initiation stays visible at the arrowhead even for a Kafka consumer.
      const route = e.tx > e.rx ? points.slice().reverse() : points;
      const keyframes = route.map(([x, y], i) => ({ percent: i / (route.length - 1), x, y }));
      add('circle', { r: on ? 3 : 2.4, cx: 0, cy: 0 }, { fill: e.rpc ? '#c7edff' : '#ffba6b' }, 2, {
        x: route[0][0],
        y: route[0][1],
        keyframeAnimation: { loop: true, duration: 2300, keyframes },
      });
    }
  }
  for (const { x, y, hw, hh, e, rate, rtt, full } of badges) {
    const dim = chosen && chosen !== e;
    box(
      x - hw,
      y - hh,
      2 * hw,
      2 * hh,
      full ? 10 : 11,
      e === chosen ? '#38281c' : '#141c29',
      e.rpc ? (dim ? '#324054' : '#41749b') : e === chosen ? accent : '#324054',
      4,
    );
    const shortRate = rate.replace(' KiB/s', 'K').replace(' MiB/s', 'M').replace(' B/s', 'B');
    label(
      x,
      y - (full ? 6 : 0),
      portrait ? shortRate : rate,
      portrait ? 10 : full ? 12 : 10,
      dim ? muted : e.rpc ? rpcColor : ink,
      600,
      'center',
      2 * hw - 4,
    );
    if (full) label(x, y + 7, rtt, 10, dim ? muted : sub, 500, 'center', 2 * hw - 4);
    hit('metric-' + e.id, x - hw, y - hh, hw * 2, hh * 2, () => choose(e));
  }
  for (const a of shown) {
    const { x, y } = positions.get(a.uid),
      linked = !!a.edges?.length;
    const selectedEnd = chosen && (a === chosen.src || a === chosen.dst);
    const color = a.issue ? '#ff697a' : linked ? green : '#63748c';
    const hex = (radius) =>
      Array.from({ length: 6 }, (_, i) => [
        x + radius * Math.cos((i * Math.PI) / 3),
        y + radius * Math.sin((i * Math.PI) / 3),
      ]);
    if (selectedEnd)
      add('polygon', { points: hex(r + 5) }, { fill: '#3a2819', stroke: accent, lineWidth: 1.5 }, 3);
    add(
      'polygon',
      { points: hex(r) },
      { fill: '#151e2c', stroke: color, lineWidth: linked ? 2.1 : 1.35, lineDash: linked ? null : [4, 3] },
      4,
    );
    add('polygon', { points: hex(r * 0.81) }, { fill: '#1c2736', stroke: '#354155', lineWidth: 1 }, 4);
    glyph(a.icon === 'records' ? 'kafkaDark' : a.icon, x, y, r * 1.12);
    const text = shortName(a);
    label(
      x,
      y + textOffset,
      text,
      nameSize,
      selectedEnd ? accent : linked ? ink : muted,
      600,
      'center',
      nodeTextWidth,
    );
    Object.assign(elements.at(-1).style, { stroke: bg, lineWidth: 4, lineJoin: 'round' });
    hit(
      'map-pod-' + a.uid,
      x - Math.max(21, r),
      y - Math.max(19, r),
      Math.max(42, r * 2),
      Math.max(19, r) + textOffset + 9,
      () => traffic(a),
    );
  }
  if (zoom > 1 && shown.length) {
    // Clip the transformed graph, keeping toolbar and measurements fixed.
    const clip = { x: pad, y: top - 12, width, height: footer - top + 12 };
    const children = elements.splice(graphStart);
    children.unshift({ type: 'rect', shape: clip, style: { fill: 'rgba(0,0,0,0)' }, cursor: 'move' });
    const offset = (start, size, fraction) => (1 - zoom) * (start + size * fraction);
    const center = selected.pan || [0.5, 0.5];
    const group = {
      type: 'group',
      name: 'viewport',
      draggable: true,
      cursor: 'move',
      children,
      scaleX: zoom,
      scaleY: zoom,
      x: offset(clip.x, clip.width, center[0]),
      y: offset(clip.y, clip.height, center[1]),
      ondrag() {
        const clamp = (n) => Math.min(1, Math.max(0, n));
        selected.pan = [
          clamp((this.x / (1 - zoom) - clip.x) / clip.width),
          clamp((this.y / (1 - zoom) - clip.y) / clip.height),
        ];
        this.x = offset(clip.x, clip.width, selected.pan[0]);
        this.y = offset(clip.y, clip.height, selected.pan[1]);
      },
    };
    elements.push({ type: 'group', clipPath: { type: 'rect', shape: clip }, children: [group] });
  }
  if (!shown.length)
    label(
      w / 2,
      (top + bottom) / 2,
      live ? '최근 통신이 관측된 파드가 없습니다' : 'Kubernetes 수집 대기 중',
      14,
      sub,
      500,
      'center',
      inner,
    );
  box(0, footer, w, h - footer, 0, panel);
  stroke([
    [0, footer],
    [w, footer],
  ]);
  if (chosen) {
    edgeDetail(chosen);
    button('clear-edge', w - pad - (small ? 37 : 35), footer + (small ? 78 : 53), 34, '×', leave, false, 25);
  } else {
    label(
      pad,
      footer + 20,
      !live
        ? 'Kubernetes 수집 대기 중'
        : !reporting
          ? 'TCP 수집 대기 중'
          : zoom > 1
            ? '드래그로 이동    ·    배율을 누르면 전체 화면 맞춤'
            : small
              ? '최근 60초 · ' + connected.length + '개 파드 통신'
              : '최근 60초    /    통신 파드 ' +
                connected.length +
                '개    ·    표시한 연결 ' +
                overviewEdges.length +
                '개    ·    브로커 간 연결 ' +
                hidden +
                '개 숨김',
      small ? 12 : 14,
      ink,
      600,
      'left',
      inner,
    );
    const y = footer + 46;
    stroke(
      [
        [pad, y],
        [pad + 32, y],
      ],
      '#d57c42',
      2.5,
    );
    label(pad + 40, y, '서비스 통신', 12, ink, 600);
    stroke(
      [
        [pad + 128, y],
        [pad + 165, y],
      ],
      rpcColor,
      2.5,
      [6, 5],
    );
    label(pad + 173, y, 'Flink RPC', 12, rpcColor, 600);
    if (!small)
      label(
        pad + 284,
        y,
        '화살표  TCP 연결 시작 방향    ·    이동점  주 전송 방향    ·    선 굵기  양방향 처리량',
        12,
        sub,
        500,
        'left',
        inner - 284,
      );
    label(
      pad,
      footer + 69,
      small
        ? '브로커 간 연결 ' + hidden + '개 숨김  ·  Kafka 선택 시 상세 보기'
        : 'Kafka 브로커를 누르면 내부 통신도 보입니다. 연결선을 누르면 송수신량과 TCP RTT가 표시됩니다.',
      small ? 11 : 12,
      muted,
      500,
      'left',
      inner,
    );
    if (small) label(pad, footer + 91, 'B = B/s   ·   K = KiB/s   ·   M = MiB/s', 10, muted);
  }
}
