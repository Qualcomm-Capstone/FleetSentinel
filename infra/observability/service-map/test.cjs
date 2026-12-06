// node test.cjs <generated dashboard> [Grafana API frames]
const assert = require('node:assert/strict');
const fs = require('node:fs');
const read = (path) => JSON.parse(fs.readFileSync(path, 'utf8'));
const panel = read(process.argv[2]).panels[0];
assert.equal(panel.type, 'volkovlabs-echarts-panel');
const code = new Function('context', panel.options.getOption);
const now = Date.now() / 1000;
const field = (signal, n, labels = {}) => ({
  fields: [{ type: 'number', labels: { signal, ...labels }, values: [n] }],
});
const worker = (exported_node) => [
  field('nodeInfo', now, { exported_node }),
  field('nodeReady', 1, { exported_node }),
];
const pod = (uid, exported_pod, exported_node, phase = 'Running', ready = 1, ns = 'fleetsentinel') => [
  field('podInfo', now, { uid, exported_pod, exported_node, exported_namespace: ns, node: 'scraper-host' }),
  field('phase', 1, { uid, phase }),
  field('ready', ready, { uid }),
  field('restarts', 0, { uid }),
];
const base = [
  field('latest', now),
  ...worker('test-aa'),
  ...worker('test-bb'),
  ...worker('test-empty'),
  ...pod('a', 'kafka-0', 'test-aa'),
  ...pod('b', 'kafka-1', 'test-bb', 'Running', 0),
  ...pod('c', 'finished', 'test-bb', 'Succeeded', 0),
  ...pod('d', 'unassigned', '', 'Pending', 0),
  ...pod('e', 'another', '', 'Pending', 0),
  ...pod('f', 'dns', 'test-aa', 'Running', 1, 'kube-system'),
];
function harness(w) {
  let view, target;
  const chart = { getWidth: () => w, getHeight: () => 818, setOption: (o) => (view = o.graphic.elements) };
  const nav = { locationService: { push: (url) => (target = url) } };
  const render = (series, timeRange) =>
    chart.setOption(code({ panel: { chart, data: { series, timeRange } }, grafana: nav }));
  const find = (name) => view.find((g) => g.name === name);
  const click = (name) => {
    const item = find(name);
    assert(item, 'missing ' + name);
    item.onclick();
  };
  return {
    render,
    find,
    click,
    chart,
    view: () => view,
    target: () => target,
    labels: () => view.filter((g) => g.type === 'text').map((g) => g.style.text),
  };
}
for (const width of [360, 390, 760, 980, 1350, 1920]) {
  const t = harness(width);
  t.render([]);
  assert(t.labels().includes('수집 대기'));
  t.render(base);
  assert(t.labels().includes('노드 3'));
  assert(t.labels().includes('파드 5'));
  assert(t.labels().includes('이상 3'));
  assert(!t.labels().some((x) => /NaN|undefined|scraper-host/.test(x)));
  for (const g of t.view().filter((g) => g.type === 'image')) {
    assert(g.style.x >= 0 && g.style.x + g.style.width <= width);
    assert(g.style.image.startsWith('data:image/svg+xml;base64,'));
  }
  t.click('tab-issues');
  assert(t.find('pod-b') && t.find('pod-d') && !t.find('pod-a'));
  t.click('tab-done');
  assert(t.find('pod-c') && !t.find('pod-b'));
  t.click('tab-system');
  t.click('pod-f');
  assert(!t.find('logs'));
  t.click('tab-nodes');
  t.click('node-test-aa');
  assert(t.find('pod-a') && !t.find('pod-b'));
  t.click('pod-a');
  t.click('logs');
  assert(t.target().includes('var-pod=kafka-0'));
  t.render(base.filter((f) => f.fields[0].labels.uid !== 'a').concat(pod('new', 'kafka-0', 'test-bb')));
  assert.equal(t.chart.fleetSelection.uid, '');
  t.click('clear-host');
  assert(t.find('pod-new') && !t.find('pod-a'));
  t.click('tab-nodes');
  t.render([field('latest', now - 80), ...base.slice(1)]);
  assert(t.labels().includes('수집 대기'));
}
const peer = (uid, name, ip, start = now - 100) => [
  ...pod(uid, name, 'test-aa').slice(1),
  field('podInfo', now, {
    uid,
    exported_pod: name,
    exported_node: 'test-aa',
    exported_namespace: 'fleetsentinel',
    pod_ip: ip,
  }),
  field('start', start, { uid }),
];
const peers = [
  field('latest', now),
  ...worker('test-aa'),
  ...peer('x', 'custom-client', '10.0.0.1'),
  ...peer('y', 'custom-server', '10.0.0.2'),
];
const observed = (age = 2) => field('observer', now - age, { server_uid: 'y' });
const socket = (port, rx, tx, ms, n, age = 3, ip = '10.0.0.1') =>
  Object.entries({ tcpIn: rx, tcpOut: tx, tcpSeen: now - age, tcpRtt: ms, tcpSamples: n }).map(([k, v]) =>
    field(k, v, { server_uid: 'y', client_ip: ip, server_port: String(port) }),
  );
const traffic = socket(9092, 500, 12, 2, 3);
for (const w of [360, 760, 1350]) {
  const t = harness(w);
  for (const extra of [
    [],
    [observed(30), ...traffic],
    [observed(), ...socket(9092, 1, 0, 2, 3, 62)],
    [observed(), ...socket(9092, 0, 0, 2, 3)],
    [observed(), ...socket(9092, 1, 1, 2, 3, 1, '10.0.0.8')],
    [observed(), ...traffic, field('start', now - 1, { uid: 'x' })],
    [observed(), ...traffic, ...peer('z', 'duplicate', '10.0.0.1')],
    [observed(), ...traffic, field('latest', now - 90)],
  ]) {
    t.render([...peers, ...extra]);
    assert(!t.view().some((g) => g.name?.startsWith('edge-')));
  }
  t.render([...peers, observed(), ...traffic, ...socket(9093, 12, 500, 6, 1)]);
  t.click('edge-x/y');
  assert(t.labels().some((s) => s.includes('1 KiB/s')));
  assert(t.labels().some((s) => s.includes('RTT 3 ms')));
  assert(t.labels().some((s) => s.includes('송신 512 B/s') && s.includes('수신 512 B/s')));
  t.click('endpoint-1');
  assert.equal(t.chart.fleetSelection.uid, 'y');
  t.click('all');
  assert(t.find('edge-x/y'));
  t.render([...peers, observed(), ...socket(9092, 0, 450, 0, 0)]);
  t.click('metric-x/y');
  assert(t.labels().some((s) => s.includes('RTT —')));
  t.render(peers);
  assert(!t.find('edge-x/y'));
}
// Two disconnected components, one idle Pod, and two distinct initiation
// directions between the same pair. None can be lost to automatic focus.
const split = [
  ...peers,
  observed(),
  ...traffic,
  ...peer('i', 'idle', '10.0.0.9'),
  ...peer('m', 'external-reader', '10.0.0.3'),
  ...peer('n', 'external-writer', '10.0.0.4'),
];
for (const [uid, ip] of [
  ['x', '10.0.0.2'],
  ['n', '10.0.0.3'],
]) {
  split.push(field('observer', now - 1, { server_uid: uid }));
  const rows = socket(8123, 20, 30, 4, 2, 3, ip);
  for (const row of rows) row.fields[0].labels.server_uid = uid;
  split.push(...rows);
}
const ids = (t, prefix) =>
  t
    .view()
    .filter((g) => g.name?.startsWith(prefix))
    .map((g) => g.name.slice(prefix.length))
    .sort();
{
  const t = harness(1350);
  const endpoints = [
    field('latest', now),
    ...worker('test-aa'),
    observed(),
    ...peer('x', 'flink-taskmanager-a', '10.0.0.1'),
    ...peer('y', 'flink-jobmanager-b', '10.0.0.2'),
  ];
  const hasDash = () =>
    t
      .view()
      .some(
        (g) => g.type === 'polyline' && g.style.lineDash?.join(',') === '6,5' && g.shape.points.length > 2,
      );
  t.render(endpoints);
  assert(!t.find('edge-x/y'));
  t.render([...endpoints, ...socket(6123, 515, 121, 1.4, 4)]);
  assert(hasDash());
  t.click('edge-x/y');
  assert(t.labels().some((s) => s.includes('Flink RPC') && s.includes('6123')));
  t.click('endpoint-1');
  assert(hasDash());
  t.click('all');
  t.render([...endpoints, ...traffic]);
  assert(t.find('edge-x/y') && !hasDash());
}
for (const w of [360, 390, 760, 980, 1350, 1920]) {
  const t = harness(w);
  t.render(split);
  const all = ['m/n', 'x/y', 'y/x'];
  assert.deepEqual(ids(t, 'edge-'), all);
  assert.deepEqual(ids(t, 'map-pod-'), ['i', 'm', 'n', 'x', 'y']);
  t.click('connected');
  assert(!t.find('map-pod-i'));
  t.click('all');
  assert(t.find('map-pod-i'));
  t.click('edge-x/y');
  assert.deepEqual(ids(t, 'edge-'), all);
  t.click('clear-edge');
  t.click('map-pod-x');
  assert.deepEqual(ids(t, 'edge-'), ['x/y', 'y/x']);
  t.render(split);
  assert.equal(t.chart.fleetSelection.uid, 'x');
  t.click('all');
  assert.deepEqual(ids(t, 'edge-'), all);
  t.click('zoom-in');
  const group = t.view().find((g) => g.clipPath).children[0];
  assert.equal(group.scaleX, 1.25);
  group.x -= 20;
  group.ondrag();
  assert(t.chart.fleetSelection.pan[0] > 0.5);
  t.click('fit');
  assert.deepEqual(ids(t, 'edge-'), all);
  t.click('list');
  assert.deepEqual(ids(t, 'edge-'), all);
  t.click('all');
  t.click('map-pod-i');
  assert(!t.find('edge-x/y'));
  t.click('all');
  assert.deepEqual(ids(t, 'edge-'), all);
}
// An IP reused during a rolling window must not inherit the old sender's counters.
{
  const t = harness(1350);
  const last = field('start', now - 10, { uid: 'x' });
  const first = (age) =>
    field('tcpFirst', now - age, { server_uid: 'y', client_ip: '10.0.0.1', server_port: '9092' });
  for (const extra of [[], [first(30)], [first(1)]]) {
    t.render([...peers, observed(), ...traffic, last, ...extra]);
    assert(!t.find('edge-x/y'));
  }
  t.render([...peers, observed(), ...traffic, last, first(9)]);
  assert(t.find('edge-x/y'));
}
for (const width of [390, 1350]) {
  const t = harness(width);
  t.render([
    ...peers,
    ...peer('j1', 'flink-jobmanager-old', '10.0.0.8'),
    ...peer('j2', 'flink-jobmanager-new', '10.0.0.9'),
    ...peer('tm', 'flink-taskmanager-1', '10.0.0.4'),
  ]);
  const a = t.find('map-pod-j1').shape,
    b = t.find('map-pod-j2').shape;
  assert(Math.abs(a.x - b.x) >= a.width || Math.abs(a.y - b.y) >= a.height);
}
{
  const t = harness(1350);
  const past = [...peers, observed(), ...traffic].map(({ fields: [f] }) => ({
    fields: [
      {
        ...f,
        values: [
          f.values[0] -
            (['latest', 'observer', 'start', 'podInfo', 'tcpSeen'].includes(f.labels.signal) ? 120 : 0),
        ],
      },
    ],
  }));
  const to = (now - 120) * 1000,
    from = to - 900000;
  t.render(past, { to, from, raw: { to: 'now' } });
  assert(!t.find('edge-x/y'));
  t.render(past, { to, from, raw: { to } });
  assert(t.find('edge-x/y'));
  t.click('tab-pods');
  t.click('pod-x');
  t.click('logs');
  const link = new URL(t.target(), 'http://localhost');
  assert.equal(+link.searchParams.get('to'), to);
  assert.equal(+link.searchParams.get('from'), from);
}
if (process.argv[3]) {
  const frames = read(process.argv[3]);
  const expected = frames
    .filter((s) => s.fields[0].labels.signal === 'podInfo')
    .map((s) => s.fields[0].labels.uid);
  const t = harness(1350);
  t.render(frames);
  const latest = frames.find((s) => s.fields[0].labels.signal === 'latest').fields[0].values[0];
  const range = { from: (latest - 900) * 1000, to: latest * 1000, raw: { to: latest * 1000 } };
  t.render(frames, range);
  assert(t.labels().some((text) => text.startsWith('과거 · ')));
  const observedEdges = ids(t, 'edge-');
  const running = new Set(
    frames
      .map((s) => s.fields[0].labels)
      .filter((l) => l.signal === 'phase' && l.phase === 'Running')
      .map((l) => l.uid),
  );
  const workload = frames
    .map((s) => s.fields[0].labels)
    .filter((l) => l.signal === 'podInfo' && l.exported_namespace === 'fleetsentinel' && running.has(l.uid))
    .map((l) => l.uid)
    .sort();
  const inventory = frames
    .map((s) => s.fields[0].labels)
    .filter((l) => l.signal === 'podInfo' && workload.includes(l.uid));
  const brokers = new Set(inventory.filter((l) => /^kafka-\d+$/.test(l.exported_pod)).map((l) => l.uid));
  const jm = inventory.find((l) => l.exported_pod.startsWith('flink-jobmanager-'));
  const tm = inventory.filter((l) => l.exported_pod.startsWith('flink-taskmanager-'));
  const collectPages = () => {
    const result = new Set();
    do {
      const page = t.chart.fleetSelection.page;
      for (const id of ids(t, 'edge-')) result.add(id);
      if (!t.find('next-edge')) break;
      t.click('next-edge');
      if (page === t.chart.fleetSelection.page) break;
    } while (true);
    return [...result].sort();
  };
  t.click('list');
  const allEdges = collectPages();
  const internal = allEdges.filter((id) => id.split('/').every((uid) => brokers.has(uid)));
  assert.deepEqual(
    observedEdges,
    allEdges.filter((id) => !internal.includes(id)),
  );
  for (const broker of brokers) {
    t.click('all');
    t.click('map-pod-' + broker);
    assert.deepEqual(
      collectPages(),
      allEdges.filter((id) => id.split('/').includes(broker)),
    );
  }
  t.click('all');
  console.log(internal.length + ' broker links hidden in overview and reachable via broker focus');
  for (const width of [360, 390, 760, 980, 1040, 1180, 1350, 1920]) {
    const q = harness(width);
    q.render(frames, range);
    assert.deepEqual(ids(q, 'map-pod-'), workload);
    if (jm && tm.length === 2) {
      const pos = (p) => q.find('map-pod-' + p.uid).shape;
      const axis = width < 640 ? 'x' : 'y';
      const rows = tm.map((p) => pos(p)[axis]);
      assert(pos(jm)[axis] > Math.min(...rows) && pos(jm)[axis] < Math.max(...rows));
    }
    assert.deepEqual(ids(q, 'edge-'), observedEdges);
    assert.deepEqual(ids(q, 'metric-'), observedEdges, 'missing badges at ' + width);
    const boxes = q
      .view()
      .filter((g) => g.name?.startsWith('metric-'))
      .map((g) => g.shape);
    for (const [i, a] of boxes.entries()) {
      assert(a.x >= 0 && a.x + a.width <= width && a.y >= 155 && a.y + a.height <= 724);
      for (const b of boxes.slice(i + 1))
        assert(
          a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y,
        );
    }
  }
  const edge = t.view().find((g) => g.name?.startsWith('edge-'));
  assert(edge, 'no measured live traffic');
  t.click(edge.name);
  t.click('endpoint-1');
  t.click('all');
  assert.deepEqual(ids(t, 'edge-'), observedEdges);
  console.log(
    workload.length + ' workload pods, ' + observedEdges.length + ' directed edges and labels at 8 widths',
  );
  const found = new Set();
  for (const tab of ['pods', 'done']) {
    t.click('tab-' + tab);
    do {
      const before = t.chart.fleetSelection.page;
      for (const item of t.view()) if (item.name?.startsWith('pod-')) found.add(item.name.slice(4));
      t.click('next-page');
      if (t.chart.fleetSelection.page === before) break;
    } while (true);
  }
  assert.deepEqual(found, new Set(expected));
  console.log(found.size + ' actual Pod UIDs reachable');
}
console.log('6 widths passed: filters, failures, rescheduling, late data, logs and pagination');
