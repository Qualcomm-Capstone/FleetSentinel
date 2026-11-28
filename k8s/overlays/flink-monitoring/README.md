# Flink monitoring on kind

Run FleetSentinel’s alert and storage jobs on the dedicated `fleetsentinel-observe` cluster. Grafana shows Kafka input, Flink backpressure and checkpoints, and ClickHouse writes.

## Deploy

Install Docker, kind, kubectl, Helm, OpenSSL and the project’s Java toolchains. Allocate 4 CPUs, 7 GiB of memory and 24 GiB of disk to Docker. Run from the repository root.

```sh
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
bash k8s/overlays/flink-monitoring/deploy.sh
kubectl --kubeconfig ~/.kube/fleetsentinel-observe.yaml --context kind-fleetsentinel-observe \
  -n monitoring port-forward service/fleet-grafana 13002:80
```

Open [Flink Overview](http://localhost:13002/d/flink-overview) for live metrics or [Flink Validation](http://localhost:13002/d/flink-validation) for the last completed run.

## Validate

From a second terminal at the repository root, run the three scenarios in sequence. The delay scenario slows ClickHouse responses. The restart scenario deletes one TaskManager while telemetry is arriving.

```sh
bash k8s/overlays/flink-monitoring/validate.sh "evidence/flink-$(date +%Y%m%d-%H%M%S)"
```

Each run writes `steady.json`, `delay.json` and `restart.json` to the dated directory. Use these files to check per-vehicle alert order and missing or unexpected ClickHouse keys.

All three scenarios use the same background rate (600 records/s by default). Set `FLEET_VALIDATION_RATE` to compare the scenarios at another rate. The producer sends Protobuf records directly to Kafka. The measured path starts after the vehicle and MQTT bridge. A producer scheduling lag over 100 ms invalidates the run.
