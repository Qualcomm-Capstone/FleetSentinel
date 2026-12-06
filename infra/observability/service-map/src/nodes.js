function drawNodes(view) {
  const {
    w,
    h,
    small,
    pad,
    inner,
    footer,
    border,
    ink,
    sub,
    muted,
    accent,
    base,
    p,
    live,
    box,
    stroke,
    label,
    circle,
    glyph,
    button,
    hit,
    graph,
    actions,
    inventory,
    podMetric,
  } = view;
  const { workers, active } = inventory;
  const { overviewEdges, reporting } = graph;
  const { selected, set, tab, pick, traffic } = actions;
  if (!small) {
    const count = w >= 1070 ? 3 : 2;
    const span = (inner + 12) / count;
    if (!overviewEdges.length)
      label(
        w / 2,
        151,
        reporting ? '최근 60초간 표시할 서비스 연결이 없습니다' : 'TCP 수집 대기',
        14,
        sub,
        500,
        'center',
      );
    overviewEdges.slice(0, count).forEach((e, i) => {
      const x = pad + i * span,
        mid = x + (span - 12) / 2;
      box(x, 112, span - 12, 75, 9, '#fff', border);
      glyph(e.src.icon, x + 24, 135, 23);
      glyph(e.dst.icon, x + span - 36, 135, 23);
      label(mid, 135, nick(e.src) + '  →  ' + nick(e.dst), 13, ink, 600, 'center', span - 96);
      label(mid, 164, speed(e.rate) + '    ·    ' + latency(e), 12, blue, 600, 'center', span - 32);
      hit('top-' + e.id, x, 112, span - 12, 75, () => traffic(e.src, e.id));
    });
  }
  const cols = Math.min(Math.max(1, Math.floor((inner + 12) / 225)), Math.max(1, workers.length));
  const gap = 12,
    cw = (inner - gap * (cols - 1)) / cols;
  const offset = Math.max(0, Math.min(selected.offset, workers.length - cols));
  const cy = base + (workers.length > cols ? 34 : 0);
  if (workers.length > cols) {
    button('prev-workers', pad, base, 34, '‹', () => set({ offset: Math.max(0, offset - cols) }));
    label(
      w / 2,
      base + 14,
      offset + 1 + '–' + (offset + cols) + ' / ' + workers.length + ' 노드',
      12,
      sub,
      600,
      'center',
    );
    button('next-workers', w - pad - 34, base, 34, '›', () =>
      set({ offset: Math.min(workers.length - cols, offset + cols) }),
    );
  }
  workers.slice(offset, offset + cols).forEach((n, i) => {
    const x = pad + i * (cw + gap),
      end = footer - 12,
      items = active.filter((a) => a.host === n.name);
    const main = items
      .filter((a) => !a.system)
      .sort(
        (a, b) =>
          Number(a.issue !== true) - Number(b.issue !== true) ||
          kinds.findIndex((k) => k[1] === a.role) - kinds.findIndex((k) => k[1] === b.role) ||
          a.name.localeCompare(b.name),
      );
    const sys = items.filter((a) => a.system);
    const chosen = n.name === p?.host;
    box(x, cy, cw, end - cy, 10, '#fff', chosen ? blue : border);
    const color = !live || n.ready == null ? gray : n.ready === 1 ? teal : red;
    for (let j = 0; j < 2; j++) {
      box(x + 15, cy + 14 + 10 * j, 23, 8, 2, '#e8f1ff', blue, 3);
      circle(x + 33, cy + 18 + 10 * j, 1.45, blue, 5);
    }
    label(
      x + 46,
      cy + 23,
      n.name ? 'GKE · ' + short(n.name) : '미배정',
      cw < 260 ? 13 : 16,
      ink,
      700,
      'left',
      cw - 120,
    );
    circle(x + cw - 67, cy + 23, 3.7, color);
    label(x + cw - 13, cy + 23, items.length + ' pods', 12, sub, 600, 'right');
    hit('node-' + n.name, x, cy, cw, 73, () => tab('pods', n.name));
    [
      ['CPU', n.cpuUsed, blue],
      ['MEM', n.memUsed, violet],
    ].forEach(([title, val, c], i) => {
      const xx = x + 15 + (i * (cw - 14)) / 2,
        len = (cw - 44) / 2;
      label(xx, cy + 49, title, 11, muted, 600);
      label(xx + len, cy + 49, pct(val), 12, ink, 600, 'right');
      box(xx, cy + 61, len, 4, 2, '#edf1f7');
      if (Number.isFinite(val))
        box(
          xx,
          cy + 61,
          Math.min(1, Math.max(0, val / 100)) * len,
          4,
          2,
          val > 85 ? amber : c,
          'transparent',
          3,
        );
    });
    stroke([
      [x + 1, cy + 77],
      [x + cw - 1, cy + 77],
    ]);
    const start = cy + 84,
      bottom = end - 45,
      capacity = Math.max(1, Math.floor((bottom - start) / 34));
    const overflow = main.length > capacity;
    const rows = main.slice(0, overflow ? capacity - 1 : capacity);
    const rh = Math.min(50, (bottom - start) / Math.max(1, rows.length + (overflow ? 1 : 0)));
    rows.forEach((a, j) => {
      const y = start + rh * (j + 0.5),
        isOn = a.uid === p?.uid;
      const dim = p?.name && !isOn && !p.system;
      if (isOn) box(x + 7, y - rh / 2 + 1, cw - 14, rh - 2, 6, '#eaf2ff', '#b6d0f7', 2);
      circle(x + 28, y, 14, '#fff', 3, isOn ? blue : border);
      glyph(a.icon, x + 28, y, 21);
      const nick = a.name.replace(/-[a-z0-9]{8,10}-([a-z0-9]{5})$/, '-$1');
      const title = a.role === 'tm' ? 'TM · ' + (a.jobNames || 'TaskManager') + ' · ' + short(a.name) : nick;
      const detail = rh >= 42;
      label(
        x + 51,
        y - (detail ? 8 : 0),
        title,
        cw > 280 ? 14 : 12,
        isOn ? blue : dim ? muted : ink,
        600,
        'left',
        cw - 79,
      );
      if (detail) label(x + 51, y + 10, podMetric(a), 11, a.issue ? a.color : sub, 400, 'left', cw - 80);
      circle(x + cw - 19, y, 4.3, a.color);
      hit('pod-' + a.uid, x + 6, y - rh / 2, cw - 12, rh, () => pick(a));
    });
    if (overflow)
      button(
        'more-' + n.name,
        x + 12,
        bottom - 31,
        cw - 24,
        '+' + (main.length - rows.length) + '개 더 보기',
        () => tab('pods', n.name),
      );
    if (!main.length) label(x + cw / 2, (bottom + start) / 2, '워크로드 없음', 12, muted, 500, 'center');
    stroke([
      [x + 12, bottom + 3],
      [x + cw - 12, bottom + 3],
    ]);
    label(x + 14, end - 20, 'kube-system  ' + sys.length, 12, sub, 600);
    const count = Math.min(sys.length, Math.max(0, Math.floor((cw - 147) / 9)));
    sys
      .slice()
      .sort((a, b) => Number(b.issue) - Number(a.issue))
      .slice(0, count)
      .forEach((a, k) =>
        box(
          x + cw - 30 - 9 * (count - 1 - k),
          end - 25,
          6,
          11,
          2,
          a.color === teal ? '#72c7b7' : a.color,
          'transparent',
          3,
        ),
      );
    label(x + cw - 12, end - 21, '›', 18, sub, 500, 'right');
    hit('system-' + n.name, x + 4, bottom + 4, cw - 8, 39, () => tab('system', n.name));
  });
}

function drawPods(view, filters, node) {
  const {
    w,
    h,
    small,
    pad,
    inner,
    footer,
    border,
    ink,
    sub,
    muted,
    accent,
    p,
    live,
    box,
    stroke,
    label,
    circle,
    glyph,
    button,
    hit,
    actions,
    metrics,
    podMetric,
    centered,
  } = view;
  const { selected, set, tab, pick } = actions;
  const { v } = metrics;
  const list = filters[selected.tab].filter((a) => !node || a.host === node.name);
  const per = Math.max(1, Math.floor((footer - 238) / 36)),
    pages = Math.max(1, Math.ceil(list.length / per));
  const page = Math.min(selected.page, pages - 1);
  box(pad, 111, inner, footer - 122, 9, '#fff', border);
  label(
    pad + 14,
    135,
    node ? node.name || '미배정' : '전체 노드',
    small ? 12 : 14,
    ink,
    600,
    'left',
    inner - (node ? 103 : 20),
  );
  if (node) button('clear-host', w - pad - 92, 120, 80, '전체 노드', () => tab(selected.tab));
  const cols = small ? [0.04, 0.75] : [0.022, 0.44, 0.595, 0.725, 0.855, 0.975];
  const labels = small ? ['POD', '상태'] : ['POD', 'NAMESPACE', 'NODE', '상태', '재시작', '경과'];
  box(pad + 1, 157, inner - 2, 30, 0, '#f0f5fb');
  cols.forEach((t, i) => label(pad + inner * t, 172, labels[i], 11, sub, 600, i === 5 ? 'right' : 'left'));
  if (!list.length)
    centered(
      !live
        ? '수집 대기 중'
        : selected.tab === 'issues'
          ? '현재 준비 상태에 이상이 있는 파드가 없습니다'
          : '해당 파드가 없습니다',
    );
  list.slice(page * per, (page + 1) * per).forEach((a, i) => {
    const y = 205 + i * 36;
    if (a.uid === p?.uid) box(pad + 2, y - 17, inner - 4, 34, 4, '#eaf2ff');
    stroke(
      [
        [pad + 12, y + 17],
        [w - pad - 12, y + 17],
      ],
      '#edf1f7',
    );
    const age = v.latest - a.start;
    const values = small
      ? [a.name, a.status]
      : [
          a.name,
          a.ns,
          short(a.host),
          a.status,
          fmt(a.restarts),
          age >= 3600 ? fmt(age / 3600, 'h', 1) : fmt(Math.floor(age / 60), 'm'),
        ];
    cols.forEach((t, j) => {
      const x = pad + inner * t,
        isStatus = labels[j] === '상태';
      if (j === 0) glyph(a.icon, x + 9, y, 19);
      if (isStatus) circle(x, y, 3.8, a.color);
      label(
        x + (j === 0 ? 26 : isStatus ? 10 : 0),
        y,
        values[j],
        small ? 11 : 13,
        j === 0 ? ink : isStatus ? a.color : sub,
        500,
        j === 5 ? 'right' : 'left',
        j === 5 ? 60 : inner * ((cols[j + 1] || 1) - t) - (j === 0 ? 35 : 14),
      );
    });
    hit('pod-' + a.uid, pad + 3, y - 17, inner - 6, 34, () => pick(a));
  });
  label(pad + 15, footer - 31, list.length + ' pods', 12, sub);
  button('prev-page', w - pad - 144, footer - 45, 34, '‹', () => set({ page: Math.max(0, page - 1) }));
  label(w - pad - 79, footer - 31, page + 1 + ' / ' + pages, 12, sub, 600, 'center');
  button('next-page', w - pad - 48, footer - 45, 34, '›', () => set({ page: Math.min(pages - 1, page + 1) }));
}
