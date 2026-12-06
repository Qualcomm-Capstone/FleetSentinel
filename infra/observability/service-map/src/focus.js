// Per-pod view and the paginated list share selection and edge details.
function drawFocus(view) {
  const {
    w,
    h,
    small,
    pad,
    inner,
    footer,
    panel,
    ink,
    sub,
    muted,
    border,
    accent,
    highlight,
    elements,
    add,
    box,
    stroke,
    circle,
    label,
    glyph,
    button,
    hit,
    edgeDetail,
    centered,
    p,
    graph,
    actions,
    metrics,
    podMetric,
    live,
    time,
  } = view;
  const { edges, reporting } = graph;
  const { selected, tab, set, traffic, logs } = actions;
  const { inserts } = metrics;
  const { recent, now } = time;
  const flowColor = '#86bbff';
  const list = selected.list || small;
  const hub = p;
  const all = !!selected.list;

  const neighbors = all ? edges : (hub?.edges || []).slice().sort((a, b) => b.rate - a.rate);
  const left = neighbors.filter((e) => e.dst === hub).sort((a, b) => a.src.name.localeCompare(b.src.name));
  const right = neighbors.filter((e) => e.src === hub).sort((a, b) => a.dst.name.localeCompare(b.dst.name));
  const per = Math.max(1, Math.floor((footer - 239) / (list ? (small ? 74 : 48) : 66)));
  const pages = Math.max(1, Math.ceil((list ? neighbors.length : Math.max(left.length, right.length)) / per));
  const page = Math.min(selected.page, pages - 1);
  const slice = (items) => items.slice(page * per, (page + 1) * per);
  const shown = list ? slice(neighbors) : slice(left).concat(slice(right));
  const chosen =
    shown.find((e) => e.id === selected.edge) || shown.slice().sort((a, b) => b.rate - a.rate)[0];
  const open = (e) => set({ edge: e.id });
  const top = 206,
    end = footer - 52;
  box(pad, 112, inner, footer - 125, 10, panel, border);
  label(
    pad + 16,
    137,
    small ? '최근 60초 · TCP' : '파드 간 TCP 통신   ·   최근 60초',
    small ? 13 : 16,
    ink,
    700,
  );
  if (!small) {
    label(
      pad + 253,
      137,
      all
        ? '연결 목록 · Kafka 내부 포함'
        : nick(hub) + ' 중심' + (hub.role === 'kafka' ? '  ·  브로커 간 통신 포함' : ''),
      13,
      accent,
      600,
      'left',
      inner - 490,
    );
    button(
      'list',
      w - pad - 103,
      123,
      88,
      '연결 목록',
      () => set({ uid: '', list: true, edge: '', page: 0 }),
      all,
    );
  }
  button('all', w - pad - (small ? 111 : 202), 123, 96, '← 전체 맵', () => tab('traffic'));
  stroke([
    [pad + 1, 161],
    [w - pad - 1, 161],
  ]);
  if (!shown.length && hub) {
    const cy = (top + end) / 2;
    glyph(hub.icon === 'records' ? 'kafkaDark' : hub.icon, w / 2, cy - 65, 48);
    label(w / 2, cy - 15, hub.name, small ? 12 : 16, ink, 600, 'center', inner - 18);
    label(
      w / 2,
      cy + 11,
      hub.status + '    ·    ' + (hub.ip || '—') + '    ·    GKE ' + short(hub.host),
      12,
      sub,
      500,
      'center',
      inner - 20,
    );
    label(
      w / 2,
      cy + 43,
      !reporting ? 'TCP 수집 대기 중' : '수집 대상 포트에서 최근 60초간 관측된 연결이 없습니다',
      small ? 11 : 13,
      muted,
      500,
      'center',
      inner - 16,
    );
    button('hub-logs', w / 2 - 55, cy + 69, 110, 'Loki 로그 ↗', () => logs(hub));
  } else if (!shown.length) centered(!reporting ? 'TCP 수집 대기 중' : '최근 60초간 관측된 통신이 없습니다');
  if (list) {
    const cols = [0.032, 0.335, 0.64, 0.82];
    if (!small)
      ['클라이언트 파드', '서버 파드', '양방향 처리량', 'TCP RTT'].forEach((t, i) =>
        label(pad + inner * cols[i], 183, t, 12, sub, 600),
      );
    else
      label(
        pad + 13,
        183,
        all ? '클라이언트 → 서버  ·  양방향 합계' : nick(hub) + '  ·  양방향 합계',
        12,
        sub,
        600,
        'left',
        inner - 24,
      );
    shown.forEach((e, i) => {
      const rh = small ? 74 : 48,
        y = top + i * rh;
      if (chosen === e) box(pad + 4, y, inner - 8, rh, 5, '#233550');
      stroke(
        [
          [pad + 12, y + rh],
          [w - pad - 12, y + rh],
        ],
        border,
      );
      if (small) {
        label(
          pad + 14,
          y + 21,
          (e.rpc ? 'RPC · ' : '') + nick(e.src) + '  →  ' + nick(e.dst),
          13,
          ink,
          600,
          'left',
          inner - 28,
        );
        label(
          pad + 14,
          y + 49,
          speed(e.rate) + '   ·   ' + latency(e),
          12,
          flowColor,
          600,
          'left',
          inner - 28,
        );
      } else {
        [e.src, e.dst].forEach((a, j) => {
          const x = pad + inner * cols[j];
          glyph(a.icon === 'records' ? 'kafkaDark' : a.icon, x + 11, y + 24, 23);
          label(x + 31, y + 24, nick(a), 13, ink, 600, 'left', inner * 0.26 - 30);
        });
        label(pad + inner * 0.308, y + 24, e.rpc ? 'RPC' : '→', e.rpc ? 11 : 16, flowColor, 600, 'center');
        label(pad + inner * cols[2], y + 24, speed(e.rate), 13, flowColor, 600);
        label(pad + inner * cols[3], y + 24, fmt(e.rtt, ' ms', 3), 13, sub, 600);
      }
      hit('edge-' + e.id, pad + 4, y, inner - 8, rh, () => open(e));
    });
  } else if (shown.length) {
    const cx = w / 2,
      cy = (top + end) / 2;
    const side = Math.min(246, inner * 0.208),
      radius = Math.min(54, inner * 0.057),
      wide = w >= 1020;
    const title = (a) => (a.role === 'tm' ? 'TM · ' + short(a.name) : nick(a));
    const subtitle = (a) => (a.jobNames || 'GKE · ' + short(a.host)) + (wide ? '    /    ' + a.ip : '');
    label(pad + 19, 184, '이 파드에 연결한 클라이언트  ' + left.length, 12, sub, 600, 'left', inner * 0.37);
    label(w - pad - 19, 184, '이 파드가 연결한 서버  ' + right.length, 12, sub, 600, 'right', inner * 0.37);
    label(cx, 184, '선택한 파드', 12, muted, 600, 'center');
    for (const [direction, items] of [
      [-1, slice(left)],
      [1, slice(right)],
    ]) {
      const incoming = direction < 0;
      const step = Math.min(106, (end - top) / Math.max(1, items.length));
      const x = incoming ? pad + 16 : w - pad - 16 - side;
      const outer = incoming ? x + side : x,
        innerX = cx + direction * (radius + 6);
      const elbow = innerX + 0.24 * (outer - innerX);
      const mid = (outer + elbow) / 2;
      items.forEach((e, i) => {
        const a = incoming ? e.src : e.dst,
          y = cy + (i - (items.length - 1) / 2) * step;
        const color = e.rpc ? rpcColor : incoming ? '#76baff' : '#bb9eff',
          on = chosen === e;
        const paint = on || e.rpc ? color : incoming ? '#709cdd' : '#a58cde';
        const thick = Math.min(5, 1 + Math.log10(1 + e.rate) / 1.6);
        const branch = cy + (y - cy) * Math.min(0.16, (radius * 1.35) / (step * items.length));
        const tip = incoming ? innerX : outer;
        stroke(
          [
            [outer, y],
            [elbow, y],
            [innerX + direction * 13, branch],
            [innerX, branch],
          ],
          paint,
          thick,
          e.dash,
          2,
        );
        const ty = incoming ? branch : y;
        add(
          'polygon',
          {
            points: [
              [tip, ty],
              [tip - 8, ty - 4.5],
              [tip - 8, ty + 4.5],
            ],
          },
          { fill: paint },
          3,
        );
        const space = Math.abs(outer - elbow) - 4;
        label(
          mid,
          y - 14,
          (e.rpc && wide ? 'RPC  ·  ' : '') + speed(e.rate),
          wide ? 13 : 11,
          on ? color : ink,
          700,
          'center',
          space,
        );
        label(mid, y + 14, latency(e), wide ? 12 : 10, sub, 500, 'center', space);
        hit('edge-' + e.id, Math.min(outer, elbow), y - 27, space, 54, () => open(e));
        box(x, y - 27, side, 54, 8, on ? '#213047' : '#171f2f', on ? color : border, 3);
        glyph(a.icon === 'records' ? 'kafkaDark' : a.icon, x + 22, y, wide ? 29 : 23);
        label(x + 43, y - 9, title(a), wide ? 14 : 12, ink, 600, 'left', side - 51);
        label(x + 43, y + 10, subtitle(a), wide ? 11 : 10, sub, 500, 'left', side - 51);
        circle(x + 4, y - 23, 4, a.color, 6, '#fff', 1);
        hit('peer-' + e.id, x, y - 27, side, 54, () => traffic(a, e.id));
      });
    }
    circle(cx, cy, radius + 6, '#223451', 3);
    circle(cx, cy, radius, '#fff', 4, blue, 2);
    glyph(hub.icon, cx, cy, radius * 1.35);
    const below = cy + radius + 26;
    label(cx, below, title(hub), wide ? 17 : 14, ink, 700, 'center', inner * 0.32);
    label(cx, below + 22, subtitle(hub), 12, sub, 500, 'center', inner * 0.34);
    const sink = inserts.get(hub.name);
    if (sink?.insertCalls > 0)
      label(
        cx,
        below + 47,
        'INSERT 평균 ' + fmt(sink.insertTime / sink.insertCalls, ' ms', 1),
        13,
        '#c5adff',
        600,
        'center',
        inner * 0.37,
      );
    hit('hub', cx - radius, cy - radius, 2 * radius, 2 * radius, () => logs(hub));
  }
  const guide = small
    ? '처리량 높은 순'
    : w > 950
      ? '화살표는 TCP 연결 시작 방향   ·   선 굵기는 양방향 합계   ·   파드를 누르면 중심 이동   ·   선을 누르면 상세 보기'
      : '연결 시작 방향   ·   양방향 합계   ·   선 선택 시 상세 보기';
  label(pad + 15, footer - 34, guide, 12, sub, 500, 'left', inner - (pages > 1 ? 170 : 25));
  if (pages > 1) {
    button('prev-edge', w - pad - 143, footer - 48, 34, '‹', () =>
      set({ page: Math.max(0, page - 1), edge: '' }),
    );
    label(w - pad - 78, footer - 34, page + 1 + ' / ' + pages, 12, sub, 600, 'center');
    button('next-edge', w - pad - 47, footer - 48, 34, '›', () =>
      set({ page: Math.min(pages - 1, page + 1), edge: '' }),
    );
  }
  box(0, footer, w, h - footer, 0, panel);
  stroke([
    [0, footer],
    [w, footer],
  ]);
  if (chosen) edgeDetail(chosen);
  else
    label(
      pad,
      footer + 28,
      '수집 대상   ·   MQTT, Kafka, 검증 프록시, ClickHouse, JobManager',
      small ? 11 : 13,
      sub,
      500,
      'left',
      inner,
    );
  return { animation: false, graphic: { elements } };
}
