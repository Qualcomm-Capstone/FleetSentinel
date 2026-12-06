// Grafana instant queries are evaluated at the end of the selected interval.
// With no explicit historical selection, never backdate a disconnected dashboard.
function observationTime(data, wallClock = Date.now()) {
  const range = data.timeRange ?? data.request?.range;
  const raw = range?.raw?.to ?? data.request?.range?.raw?.to;
  const end = Number(range?.to?.valueOf());
  const historical = raw != null && raw !== 'now' && Number.isFinite(end) && end <= wallClock;
  const now = (historical ? end : wallClock) / 1000;
  const start = Number(range?.from?.valueOf());
  const period = historical ? { from: Number.isFinite(start) ? start : end - 1800000, to: end } : null;
  const recent = (t, limit) => t <= now + 3 && t > now - limit;
  return { now, historical, period, recent };
}

function decodeFrames(data) {
  const v = {},
    hosts = new Map(),
    byUid = new Map(),
    flink = new Map();
  const receivers = new Map(),
    sockets = new Map(),
    inserts = new Map();
  const entry = (m, k) => {
    if (!m.has(k)) m.set(k, {});
    return m.get(k);
  };
  for (const frame of data.series) {
    for (const f of frame.fields) {
      if (f.type !== 'number' || !f.labels?.signal) continue;
      const l = f.labels,
        k = l.signal,
        raw = f.values[f.values.length - 1];
      if (raw == null || !Number.isFinite(+raw)) continue;
      const n = +raw;
      if (k === 'observer') receivers.set(l.server_uid, n);
      else if (l.server_uid && l.client_ip && l.server_port) {
        const row = entry(sockets, [l.server_uid, l.client_ip, l.server_port].join('/'));
        Object.assign(row, { uid: l.server_uid, ip: l.client_ip, port: l.server_port, [k]: n });
      } else if (k === 'insertCalls' || k === 'insertTime') entry(inserts, l.pod)[k] = n;
      else if (l.uid) {
        const p = entry(byUid, l.uid);
        if (k === 'podInfo')
          Object.assign(p, {
            uid: l.uid,
            name: l.exported_pod,
            ns: l.exported_namespace,
            host: l.exported_node || '',
            ip: l.pod_ip,
            owner: l.created_by_kind,
            seen: n,
          });
        else p[k] = k === 'phase' ? l.phase : k === 'waiting' ? l.reason : n;
      } else if (k === 'nodeInfo' || k === 'nodeReady') {
        const node = entry(hosts, l.exported_node);
        if (k === 'nodeInfo')
          Object.assign(node, {
            name: l.exported_node,
            ip: l.internal_ip,
            version: l.kubelet_version,
            seen: n,
          });
        else node.ready = n;
      } else if (k === 'cpuUsed' || k === 'memUsed') entry(hosts, l.node)[k] = n;
      else if (l.job_name && l.pod) entry((entry(flink, l.pod).jobs ??= new Map()), l.job_name)[k] = n;
      else v[k] = n;
    }
  }

  return { v, hosts, byUid, flink, receivers, sockets, inserts };
}
