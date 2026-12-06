// The Business Charts entry point only wires data, selection and views together.
function serviceMap(context, config, icons) {
  const { data, chart } = context.panel;
  const time = observationTime(data);
  const metrics = decodeFrames(data);
  const live = time.recent(metrics.v.latest, 35) && !data.errors?.length && !data.error;
  const inventory = buildInventory(metrics, live);
  const graph = buildGraph(metrics, inventory, time, config, live);
  const actions = interactions(context, inventory, graph, time.period, render);
  function render() {
    return renderPanel({ chart, config, icons, live, time, metrics, inventory, graph, actions });
  }
  return render();
}
