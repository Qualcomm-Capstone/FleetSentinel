const fmt = (n, s = '', digits = 0) =>
  !Number.isFinite(n) ? '—' : n.toLocaleString('en-US', { maximumFractionDigits: digits }) + s;
const pct = (n) => fmt(n, '%', 1);
const short = (name) => name?.split('-').at(-1) || '미배정';
const total = (items, key) => items.reduce((sum, p) => sum + (p[key] || 0), 0);
const speed = (n) =>
  n >= 1048576
    ? fmt(n / 1048576, ' MiB/s', 2)
    : n >= 1024
      ? fmt(n / 1024, ' KiB/s', 1)
      : n > 0 && n < 0.1
        ? '<0.1 B/s'
        : fmt(n, ' B/s', 1);
const rpcColor = '#78c9ff';
const latency = (e) => 'RTT ' + fmt(e.rtt, ' ms', 3);
const nick = (a) =>
  a.role === 'tm'
    ? 'TM · ' + (a.jobNames || short(a.name))
    : a.name.replace(/-[a-z0-9]{8,10}-([a-z0-9]{5})$/, '-$1');

function renderPanel({ chart, config, icons, live, time, metrics, inventory, graph, actions }) {
  const { now, recent, historical } = time;
  const { v, inserts } = metrics;
  const { pods, workers, active, apps, bad, byUid } = inventory;
  const { edges, overviewEdges, pairs, reporting } = graph;
  const { selected, nav, logs, set, tab, pick, traffic } = actions;
  function podMetric(a) {
    const requests = fmt(a.cpuRequest * 1000, 'm') + ' · ' + fmt(a.memoryRequest / 1048576, ' MiB');
    if (a.issue) return a.status;
    if (a.jobs.length)
      return a.jobs.map(([, m]) => 'Busy ' + pct(m.jobBusy) + '  ·  역압 ' + pct(m.jobBp)).join('  /  ');
    return (
      {
        kafka: '브로커 ' + short(a.name) + '  ·  ' + (a.ip || '—'),
        jm: fmt(v.jobs, ' jobs'),
        ch: '병합 ' + fmt(v.merges, '건') + '  ·  ' + fmt(v.rows, ' rows/s', 1),
        proxy: 'Sink INSERT  ' + fmt(v.insertMs, ' ms', 1),
        bridge: fmt(v.bridgeRate, ' ACK/s', 1),
        mqtt: 'mTLS  ·  ' + (a.ip || '—'),
        mimir: fmt(v.samples, ' samples/s'),
        loki: fmt(v.logs, ' lines/s', 1),
        tempo: fmt(v.spans, ' spans'),
        alloy: 'DaemonSet  ·  ' + (a.ip || '—'),
      }[a.role] ||
      a.ip ||
      requests
    );
  }
  const w = chart.getWidth(),
    h = chart.getHeight(),
    small = w < 700;
  const dark = selected.tab === 'traffic';
  const [bg, panel, ink, sub, muted, border, accent, highlight] = dark
    ? ['#0c1019', '#121824', '#e3e9f4', '#a8b6ce', '#8a9ab4', '#293547', '#ff994e', '#30241f']
    : ['#f5f8fc', '#fff', '#172942', '#536783', '#71839c', '#d9e2ef', blue, '#e5efff'];
  const pad = small ? 12 : 22,
    inner = w - 2 * pad,
    elements = [];
  const add = (type, shape, style, z = 1, extra = {}) =>
    elements.push({ type, shape, style, z, silent: true, ...extra });
  const box = (x, y, width, height, r, fill, stroke = 'transparent', z = 0) =>
    add('rect', { x, y, width, height, r }, { fill, stroke, lineWidth: 1 }, z);
  const stroke = (points, color = border, lineWidth = 1, dash = null, z = 1) =>
    add(
      'polyline',
      { points },
      { stroke: color, fill: null, lineWidth, lineDash: dash, lineJoin: 'round' },
      z,
    );
  const circle = (cx, cy, r, fill, z = 3, outline = 'transparent', width = 1) =>
    add('circle', { cx, cy, r }, { fill, stroke: outline, lineWidth: width }, z);
  const label = (x, y, text, size = 13, color = ink, weight = 500, align = 'left', limit = w) =>
    add(
      'text',
      {},
      {
        x,
        y,
        text: String(text),
        font: weight + ' ' + size + 'px Inter, -apple-system, "Apple SD Gothic Neo", sans-serif',
        fill: color,
        align,
        verticalAlign: 'middle',
        width: Math.max(1, limit),
        overflow: 'truncate',
        ellipsis: '…',
      },
      7,
    );
  function hit(id, x, y, width, height, onclick) {
    add('rect', { x, y, width, height, r: 6 }, { fill: 'rgba(0,0,0,0)' }, 12, {
      name: id,
      silent: false,
      cursor: 'pointer',
      onclick,
      emphasis: { style: { fill: 'rgba(34,101,213,.055)' } },
    });
  }
  function glyph(key, x, y, size) {
    if (icons[key])
      add('image', {}, { image: icons[key], x: x - size / 2, y: y - size / 2, width: size, height: size }, 5);
    else if (key === 'proxy') {
      const r = size * 0.35;
      for (const s of [-1, 1])
        stroke(
          [
            [x - s * r, y - s * r * 0.42],
            [x + s * r, y - s * r * 0.42],
            [x + s * r * 0.48, y - s * r * 0.93],
          ],
          violet,
          2.2,
          null,
          5,
        );
    } else {
      const r = size * 0.43;
      const pts = Array.from({ length: 6 }, (_, i) => [
        x + r * Math.sin((i * Math.PI) / 3),
        y - r * Math.cos((i * Math.PI) / 3),
      ]);
      add('polygon', { points: pts }, { fill: '#e4eeff', stroke: blue, lineWidth: 1.6 }, 4);
      stroke([pts[5], [x, y], pts[1]], blue, 1.1, null, 5);
      stroke([[x, y], pts[3]], blue, 1.1, null, 5);
    }
  }
  function button(id, x, y, width, title, fn, on = false, height = 28) {
    box(x, y, width, height, 6, on ? highlight : panel, on ? accent : border, 3);
    label(x + width / 2, y + height / 2, title, 12, on ? accent : sub, 600, 'center', width - 6);
    hit(id, x, y, width, height, fn);
  }
  const p = byUid.get(selected.uid);

  const node = workers.find((n) => n.name === selected.host);
  const clock = live
    ? (historical ? '과거 · ' : '') + new Date(v.latest * 1000).toLocaleTimeString('en-GB', { hour12: false })
    : '수집 대기';
  box(0, 0, w, h, 0, bg);
  box(0, 0, w, 56, 0, panel);
  glyph('kube', pad + 14, 27, 32);
  label(pad + 39, 27, 'FleetSentinel', 19, ink, 700);
  if (!small) label(pad + 192, 28, dark ? 'Service topology' : 'Kubernetes topology', 15, sub);
  if (w > 950) label(w - pad - 141, 28, 'GKE   /   ' + config.zone, 13, sub, 500, 'right');
  circle(
    w - pad - (historical ? 115 : 99),
    28,
    4,
    historical ? amber : live ? (dark ? '#42d7a2' : teal) : gray,
  );
  label(w - pad, 28, clock, 13, historical ? amber : live ? (dark ? '#42d7a2' : teal) : sub, 600, 'right');
  stroke([
    [0, 55],
    [w, 55],
  ]);
  const count =
    dark && selected.list ? edges.length : dark && p?.name ? p.edges?.length || 0 : overviewEdges.length;
  const tabs = [
    ['traffic', '통신', count],
    ['nodes', '노드', workers.filter((n) => !n.unknown).length],
    ['pods', '파드', active.length],
    ['system', '시스템', active.length - apps.length],
    ['done', '완료', pods.length - active.length],
    ['issues', '이상', bad.length],
  ];
  const tabW = small ? inner / tabs.length : Math.min(108, inner / 6);
  tabs.forEach(([key, title, count], i) => {
    const x = pad + i * tabW,
      on = selected.tab === key;
    label(
      x + tabW / 2,
      79,
      title + ' ' + (live ? count : '—'),
      small ? 11 : 14,
      on ? accent : key === 'issues' && count ? red : sub,
      on ? 700 : 500,
      'center',
      tabW,
    );
    if (on)
      stroke(
        [
          [x + 4, 99],
          [x + tabW - 4, 99],
        ],
        accent,
        2.5,
      );
    hit('tab-' + key, x, 57, tabW, 42, () => tab(key));
  });
  if (w >= 850) {
    const text = live
      ? workers.filter((n) => n.ready === 1).length +
        ' Ready 노드    /    ' +
        active.filter((p) => p.status === 'Ready').length +
        ' Ready 파드    /    ' +
        fmt(total(active, 'restarts')) +
        '회 재시작'
      : '실시간 상태 미확인';
    label(w - pad, 79, text, 13, sub, 500, 'right', inner - 6 * tabW - 8);
  }
  const footer = h - (small ? 112 : 94);
  function edgeDetail(e) {
    const sink = e.ports.includes(config.insertPort) ? inserts.get(e.src.name) : null;
    const detail = '송신 ' + speed(e.rx) + '    ·    수신 ' + speed(e.tx) + '    ·    ' + latency(e);
    if (small) {
      label(pad, footer + 15, e.src.name + '  →', 11, ink, 600, 'left', inner);
      label(
        pad,
        footer + 36,
        (e.rpc ? 'RPC  ·  ' : '') + e.dst.name + '  :  ' + e.ports.join(', '),
        11,
        ink,
        600,
        'left',
        inner,
      );
      label(pad, footer + 58, detail, 11, sub, 500, 'left', inner);
      label(w - pad - 49, footer + 91, speed(e.rate), 11, ink, 600, 'right', inner - 225);
    } else {
      label(
        pad,
        footer + 22,
        (e.rpc ? 'Flink RPC    /    ' : '') +
          e.src.name +
          '    →    ' +
          e.dst.name +
          '   :   ' +
          e.ports.join(', '),
        15,
        ink,
        600,
        'left',
        inner - 220,
      );
      label(
        pad,
        footer + 48,
        '클라이언트 기준    ' + detail + '    ·    마지막 전송 ' + fmt(Math.max(0, now - e.seen)) + '초 전',
        13,
        sub,
        500,
        'left',
        inner,
      );
      label(
        pad,
        footer + 71,
        'TCP RTT는 활성 소켓의 평활 왕복 시간 평균입니다.' +
          (sink?.insertCalls > 0
            ? '     |     송신 파드 전체 INSERT 평균  ' +
              fmt(sink.insertTime / sink.insertCalls, ' ms', 1) +
              '    ·    ' +
              fmt(sink.insertCalls, ' calls/s', 2)
            : ''),
        12,
        muted,
        500,
        'left',
        inner,
      );
    }
    [e.src, e.dst].forEach((a, i) =>
      button(
        'endpoint-' + i,
        small ? pad + 88 * i : w - pad - 207 + i * 107,
        footer + (small ? 78 : 11),
        small ? 81 : 99,
        small ? (i ? '서버 통신' : '발신 통신') : i ? '서버 중심' : '발신 파드 중심',
        () => traffic(a, e.id),
        false,
        26,
      ),
    );
  }
  const centered = (msg) => label(w / 2, (footer + 100) / 2, msg, 15, sub, 500, 'center', inner);
  const base = small ? 112 : 199;
  const filters = {
    pods: active,
    system: active.filter((p) => p.system),
    done: pods.filter((p) => p.done),
    issues: bad,
  };
  const view = {
    chart,
    config,
    live,
    time,
    metrics,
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
    base,
    podMetric,
  };
  if (dark && !selected.list && !p?.name) {
    drawOverview(view);
    return { animation: true, animationDuration: 0, graphic: { elements } };
  }
  if (!pods.length && !workers.length) centered('Kubernetes 수집 데이터가 없습니다');
  else if (dark) return drawFocus(view);
  else if (selected.tab === 'nodes') drawNodes(view);
  else drawPods(view, filters, node);
  box(0, footer, w, h - footer, 0, '#fff');
  stroke([
    [0, footer],
    [w, footer],
  ]);

  if (p?.name) {
    glyph(p.icon, pad + 15, footer + 24, 27);
    label(pad + 38, footer + 24, p.name, small ? 12 : 15, ink, 600, 'left', inner - (small ? 80 : 324));
    const details = [p.ns, short(p.host), p.ip || 'IP 미할당', p.status, '재시작 ' + fmt(p.restarts) + '회'];
    const jobs = p.jobs.map(
      ([name, m]) =>
        name + '  ·  Busy ' + pct(m.jobBusy) + '  ·  역압 ' + pct(m.jobBp) + '  ·  적체 ' + fmt(m.jobLag),
    );
    const requests =
      '요청량  ' + fmt(p.cpuRequest * 1000, 'm CPU') + '   /   ' + fmt(p.memoryRequest / 1048576, ' MiB');
    label(pad, footer + 49, details.join('    ·    '), small ? 11 : 13, sub, 500, 'left', inner);
    label(
      pad,
      footer + 72,
      [requests, ...jobs].join('     |     '),
      small ? 11 : 13,
      sub,
      500,
      'left',
      inner,
    );
    if (!p.system)
      button(
        'logs',
        small ? pad : w - pad - 156,
        small ? footer + 82 : footer + 10,
        98,
        'Loki 로그 ↗',
        () => logs(p),
        true,
        26,
      );
    if (p.edges?.length)
      button(
        'traffic-pod',
        small ? pad + 110 : w - pad - 252,
        small ? footer + 82 : footer + 10,
        84,
        '통신 ' + p.edges.length,
        () => traffic(p),
        false,
        26,
      );
    button('close', w - pad - 37, footer + 10, 36, '×', () => set({ uid: '' }));
  } else {
    const heading = node ? (node.ip || '미배정') + '   ·   ' + (node.version || '') : '관측 상태';
    label(pad, footer + 23, heading, 14, ink, 600, 'left', inner - 100);
    const diagnostics = [
      'Flink ' + fmt(v.jobs) + ' jobs',
      '적체 ' + fmt(v.lag),
      '역압 ' + pct(v.bp),
      '미복제 ' + fmt(v.under),
    ];
    const signals = [
      'Mimir ' + fmt(v.samples, ' samples/s'),
      'Loki ' + fmt(v.logs, ' lines/s', 1),
      'Tempo ' + fmt(v.spans, ' spans'),
    ];
    label(pad, footer + 48, diagnostics.join('   ·   '), small ? 11 : 13, sub, 500, 'left', inner);
    label(
      pad,
      footer + 71,
      small
        ? signals.join(' · ')
        : signals.join('     ·     ') +
            '       |       상단은 최근 60초간 양방향 전송량이 가장 큰 파드 쌍입니다.',
      small ? 10 : 12,
      muted,
      500,
      'left',
      inner,
    );
    if (!node) {
      const links = [
        ['개요', 'overview'],
        ['서브태스크', 'subtasks'],
        ['검증', 'validation'],
      ];
      if (w >= 690 || small)
        links.forEach(([title, slug], i) =>
          button(
            'link-' + slug,
            small ? pad + i * 95 : w - pad - 295 + i * 99,
            small ? footer + 83 : footer + 10,
            90,
            title + ' ↗',
            () => nav('/d/flink-' + slug + '/flink-' + slug + '?theme=light'),
            false,
            25,
          ),
        );
    }
  }
  return { animation: true, animationDuration: 0, graphic: { elements } };
}
