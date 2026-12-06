function interactions(context, inventory, graph, period, render) {
  const { chart } = context.panel;
  const { byUid, workers, active } = inventory;
  const { pairs } = graph;
  const selected = (chart.fleetSelection ??= { tab: 'traffic', uid: '', host: null, page: 0, offset: 0 });
  const focus = byUid.get(selected.uid);
  if (!focus?.name || (selected.tab === 'traffic' && !active.includes(focus))) selected.uid = '';
  if (!pairs.has(selected.edge)) selected.edge = '';
  if (selected.host !== null && !workers.some((n) => n.name === selected.host)) selected.host = null;
  const nav = (url) => {
    const target = new URL(url, 'http://grafana.local');
    if (period) for (const [key, value] of Object.entries(period)) target.searchParams.set(key, value);
    context.grafana.locationService.push(target.pathname + target.search);
  };
  function logs(p) {
    const params = new URLSearchParams({
      'var-ns': p.ns,
      'var-pod': p.name,
      ...(period ?? { from: 'now-30m', to: 'now' }),
      theme: 'light',
    });
    nav('/d/fleet-pod-logs/pod-logs?' + params);
  }
  function set(change) {
    Object.assign(selected, change);
    chart.setOption(render(), { notMerge: true });
  }
  function tab(key, host = null) {
    set({
      tab: key,
      uid: '',
      host,
      page: 0,
      offset: 0,
      edge: '',
      list: false,
      connectedOnly: false,
      zoom: 1,
      pan: null,
    });
  }
  function pick(p) {
    set({ uid: selected.uid === p.uid ? '' : p.uid });
  }
  function traffic(a, edge = '') {
    set({ tab: 'traffic', uid: a.uid, list: false, edge, page: 0, host: null });
  }

  return { selected, nav, logs, set, tab, pick, traffic };
}
