// Placement controls spacing only. Every path comes from a measured client/server pair.
function overviewPositions(workloads, width, height, portrait, chart, overviewEdges) {
  const columns = [[], [], [], [], []];
  const lane = { mqtt: 0, bridge: 1, jm: 4, kafka: 2, tm: 3, proxy: 3, ch: 4 };
  const order = (a) =>
    ['bridge', 'jm'].includes(a.role) ? 0 : a.role === 'tm' ? (a.jobNames.includes('storage') ? 2 : 1) : 3;
  for (const a of workloads) columns[lane[a.role] ?? 1].push(a);
  for (const col of columns) col.sort((a, b) => order(a) - order(b) || a.name.localeCompare(b.name));
  // Order brokers by the average row of their Flink peers. Keep that order
  // across scrapes so changing traffic doesn't shuffle the diagram.
  const brokers = columns[2];
  const keys = brokers.map((a) => a.name).join('/');
  if (chart.fleetBrokers?.keys !== keys) {
    const centers = new Map();
    for (const broker of brokers) {
      const rows = overviewEdges
        .filter((e) => e.dst === broker && columns[3].includes(e.src))
        .map((e) => columns[3].indexOf(e.src));
      centers.set(broker, rows.length ? rows.reduce((a, b) => a + b, 0) / rows.length : Infinity);
    }
    const names = brokers
      .slice()
      .sort((a, b) => centers.get(a) - centers.get(b))
      .map((a) => a.name);
    chart.fleetBrokers = { keys, names };
  }
  const rank = (a) => chart.fleetBrokers.names.indexOf(a.name);
  brokers.sort((a, b) => rank(a) - rank(b));
  const used = columns.filter((col) => col.length);
  const positions = new Map();
  const xs =
    used.length === 5
      ? [0.063, 0.227, 0.426, 0.736, 0.928]
      : used.map((_, i) => (used.length === 1 ? 0.5 : 0.13 + (i * 0.74) / (used.length - 1)));
  const breadth = portrait ? height : width,
    depth = portrait ? width : height;
  const spacing = depth / Math.max(...used.map((c) => c.length), 1);
  const r = Math.max(9, Math.min(34, breadth * 0.026, spacing * 0.19));
  used.forEach((col, i) => {
    col.forEach((a, j) => {
      const row = (n, j) => (n === 1 ? 0.5 : n === 2 ? 0.24 + j * 0.52 : 0.12 + (0.76 * j) / (n - 1));
      let y = row(col.length, j);
      if (a.role === 'mqtt' && col.length === 1 && columns[1].length === 2) y = 0.24;
      if (
        a.role === 'ch' &&
        columns[3].length >= 2 &&
        col.filter((p) => p.role === 'ch').length === 1 &&
        col.length <= 2 &&
        columns[3].some((p) => p.role === 'proxy')
      )
        y = row(columns[3].length, columns[3].length - 1);
      if (
        a.role === 'jm' &&
        col.filter((p) => p.role === 'jm').length === 1 &&
        columns[3].some((p) => p.role === 'tm')
      )
        y = 0.31;
      const x = (a.role === 'jm' && used.length === 5 ? 0.912 : xs[i]) * breadth;
      positions.set(a.uid, portrait ? { x: y * depth, y: x } : { x, y: y * depth });
    });
  });
  return { positions, r };
}

function routeEdges({ overviewEdges, positions, portrait, pairs, width, height, h, w, r }) {
  const paths = [];
  // Quadratic lanes split opposite connections and bypass intermediate Pods.
  for (const e of overviewEdges) {
    const a = positions.get(e.src.uid),
      b = positions.get(e.dst.uid);
    const dx = b.x - a.x,
      dy = b.y - a.y,
      len = Math.hypot(dx, dy);
    if (!len) continue;
    const sameLane = Math.abs(portrait ? dy : dx) < 1;
    const reverse = pairs.has(e.dst.uid + '/' + e.src.uid);
    let bend = sameLane
      ? Math.min((portrait ? height : width) * 0.099, len * 0.32)
      : reverse
        ? Math.min(45, len * 0.21)
        : 0;
    if (sameLane && !reverse && e.src.role !== e.dst.role) {
      // Route a single vertical link along the outside of its column.
      bend *= portrait ? Math.sign(dx * (a.y - h / 2)) : Math.sign(-dy * (a.x - w / 2));
    }
    if (!sameLane && !reverse && Math.abs(dy) > height * 0.53 && !portrait)
      bend = (a.x < b.x ? -1 : 1) * width * 0.032;
    const midX = (a.x + b.x) / 2 - (dy / len) * bend,
      midY = (a.y + b.y) / 2 + (dx / len) * bend;
    const points = [];
    for (let k = 0; k <= 64; k++) {
      const t = k / 64,
        f = 4 * t * (1 - t);
      const x = a.x + t * dx + f * (midX - (a.x + b.x) / 2),
        y = a.y + t * dy + f * (midY - (a.y + b.y) / 2);
      if (Math.min(Math.hypot(x - a.x, y - a.y), Math.hypot(x - b.x, y - b.y)) > r + 2) points.push([x, y]);
    }
    if (points.length < 2) points.splice(0, points.length, [a.x, a.y], [b.x, b.y]);
    paths.push({ e, points, sameLane, len });
  }
  return paths;
}
