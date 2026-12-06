const blue = '#2265d5';
const teal = '#008667',
  amber = '#cb680a',
  red = '#c82d43',
  gray = '#91a0b5',
  violet = '#7351c7';
const kinds = [
  ['mqtt-bridge', 'bridge', 'MQTT Bridge', 'bridge'],
  ['mqtt-', 'mqtt', 'EMQX', 'broker'],
  ['kafka-', 'kafka', 'Kafka', 'records'],
  ['flink-jobmanager-', 'jm', 'JobManager', 'storage'],
  ['flink-taskmanager-', 'tm', 'TaskManager', 'storage'],
  ['flink-validation-', 'proxy', '검증 프록시', 'proxy'],
  ['clickhouse-', 'ch', 'ClickHouse', 'clickhouse'],
  ['alloy-', 'alloy', 'Alloy', 'alloy'],
  ['kube-state-metrics-', 'ksm', 'Kube State Metrics', 'kube'],
  ['mimir-', 'mimir', 'Mimir', 'mimir'],
  ['loki-', 'loki', 'Loki', 'loki'],
  ['tempo-', 'tempo', 'Tempo', 'tempo'],
];

function buildInventory({ byUid, hosts, flink }, live) {
  const pods = [...byUid.values()].filter((p) => p.name).sort((a, b) => a.name.localeCompare(b.name));
  const workers = [...hosts.values()].filter((n) => n.name).sort((a, b) => a.name.localeCompare(b.name));
  for (const p of pods) {
    p.system = p.ns === 'kube-system';
    p.done = p.phase === 'Succeeded' && !p.terminating;
    const kind = (!p.system && p.owner !== 'Job' && kinds.find((k) => p.name.startsWith(k[0]))) || [
      '',
      p.system ? 'system' : 'other',
      p.name,
      'kube',
    ];
    [, p.role, p.title, p.icon] = kind;
    p.jobs = [...(flink.get(p.name)?.jobs || [])];
    p.jobNames = p.jobs.map(([s]) => s.replace(/^fleetsentinel_/, '')).join(' + ');
    p.status = !live
      ? 'Unknown'
      : p.terminating
        ? 'Terminating'
        : p.waiting ||
          (p.phase === 'Running'
            ? p.ready === 1
              ? 'Ready'
              : p.ready === 0
                ? 'Not ready'
                : 'Unknown'
            : p.phase || 'Unknown');
    p.issue = live && !p.done && p.status !== 'Ready';
    p.color =
      !live || p.status === 'Unknown'
        ? gray
        : p.done
          ? blue
          : p.status === 'Ready'
            ? teal
            : ['Terminating', 'Pending', 'ContainerCreating'].includes(p.status)
              ? amber
              : red;
    if (!hosts.get(p.host)?.name && !hosts.get(p.host)?.unknown) {
      const missing = { name: p.host, unknown: true };
      hosts.set(p.host, missing);
      workers.push(missing);
    }
  }
  const active = pods.filter((p) => !p.done),
    apps = active.filter((p) => !p.system);
  const bad = active.filter((p) => p.issue);

  return { pods, workers, active, apps, bad, byUid };
}
