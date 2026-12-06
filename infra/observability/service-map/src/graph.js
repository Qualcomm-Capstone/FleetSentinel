// Keep identity checks separate from layout. Older collectors lack the first
// timestamp, so suppress their samples for one window after an IP change.
function belongsToPod(row, src, dst, now) {
  const first = row.tcpFirst ?? now - 60;
  return first <= row.tcpSeen && first >= src.start && first >= dst.start;
}

function buildGraph({ receivers, sockets }, { active, byUid }, { now, recent }, config, live) {
  const eligible = (p) =>
    live && p?.ns === config.namespace && p.phase === 'Running' && !p.terminating && recent(p.seen, 35);
  const sources = new Map(),
    pairs = new Map();
  for (const p of active) if (eligible(p) && p.ip) sources.set(p.ip, sources.has(p.ip) ? null : p);
  const reporting = [...receivers].filter(([uid, t]) => eligible(byUid.get(uid)) && recent(t, 20)).length;
  // A socket is counted once, on the accepting side. Never infer peers from roles.
  for (const row of sockets.values()) {
    const src = sources.get(row.ip),
      dst = byUid.get(row.uid);
    if (
      !src ||
      !eligible(dst) ||
      src === dst ||
      !recent(receivers.get(row.uid), 20) ||
      !recent(row.tcpSeen, 60) ||
      !belongsToPod(row, src, dst, now) ||
      !(row.tcpIn >= 0 && row.tcpOut >= 0 && row.tcpIn + row.tcpOut > 0)
    )
      continue;
    const id = src.uid + '/' + dst.uid;
    if (!pairs.has(id))
      pairs.set(id, { id, src, dst, ports: [], rx: 0, tx: 0, weighted: 0, count: 0, seen: 0 });
    const edge = pairs.get(id);
    edge.rx += row.tcpIn;
    edge.tx += row.tcpOut;
    edge.ports.push(row.port);
    edge.seen = Math.max(edge.seen, row.tcpSeen);
    if (row.tcpRtt > 0 && row.tcpSamples > 0) {
      edge.weighted += row.tcpRtt * row.tcpSamples;
      edge.count += row.tcpSamples;
    }
  }
  const edges = [...pairs.values()];
  for (const e of edges) {
    e.rate = e.rx + e.tx;
    e.rtt = e.weighted / e.count;
    e.ports.sort();
    e.rpc = e.src.role === 'tm' && e.dst.role === 'jm' && e.ports.includes(config.rpcPort);
    e.dash = e.rpc ? [6, 5] : null;
    for (const a of [e.src, e.dst]) (a.edges ??= []).push(e);
  }
  edges.sort((a, b) => b.rate - a.rate || a.id.localeCompare(b.id));
  // The TCP observer cannot distinguish replication from controller traffic.
  // Keep broker-to-broker sessions available in the per-broker view and list.
  const overviewEdges = edges.filter((e) => e.src.role !== 'kafka' || e.dst.role !== 'kafka');

  return { pairs, edges, overviewEdges, reporting };
}
