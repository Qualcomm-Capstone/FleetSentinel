# FleetSentinel

[한국어](README.md) | [English](README-en.md)

FleetSentinel lets operators monitor autonomous vehicles in real time and replay vehicle signals alongside sensor recordings from an incident.

![Java](https://img.shields.io/badge/Java_21-ED8B00?style=flat-square&logo=openjdk&logoColor=white)
![Python](https://img.shields.io/badge/Python_3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Flink](https://img.shields.io/badge/Apache_Flink-E6526F?style=flat-square&logo=apacheflink&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?style=flat-square&logo=clickhouse&logoColor=black)
![Spring Boot](https://img.shields.io/badge/Spring_Boot_4-6DB33F?style=flat-square&logo=springboot&logoColor=white)
![React](https://img.shields.io/badge/React-61DAFB?style=flat-square&logo=react&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)

## Background

[AutoNotify](https://github.com/Qualcomm-Capstone), a Qualcomm-sponsored capstone project, detected speeding in a single vehicle. At the final presentation, reviewers asked how we would collect and store data across a fleet.

In [nuScenes mini](docs/data-design.md#4-채널별-발생량), raw camera, LiDAR, and radar files averaged 25.89 MiB per second of driving. To limit network traffic as the fleet grows, each vehicle sends selected signals, records raw data locally, and uploads only the intervals needed for investigation.

## Project Overview

Operators track vehicles on a map. When a vehicle leaves its operational design domain (ODD) or makes an unplanned stop, the console displays an alert. The operator can open a live camera feed to check the situation.

After an unexpected stop, for example, the operator can review speed and steering changes just before the alert and replay the camera frames and LiDAR point clouds from the same interval to see what was ahead. [See a replay](docs/data-design.md#1-재생-화면으로-보는-세-가지-데이터).

## System Architecture

[![FleetSentinel vehicle ingestion over MQTT, Kafka and Flink storage and alerting, MCAP uploads, and live WebRTC video](docs/fleetsentinel-architecture.png)](docs/fleetsentinel-architecture.png)

### Tech Stack

| Layer | Technologies |
|---|---|
| Vehicle and messaging | Python 3.12, SQLite, MQTT 5 (EMQX), Protobuf |
| Stream processing | Apache Kafka, Apache Flink |
| Storage | ClickHouse, PostgreSQL, MinIO |
| API and console | Java 21, Spring Boot 4, TypeScript, React, MapLibre GL |
| Live video and replay | WebRTC, MediaMTX, MCAP, Rerun |
| Local infrastructure and deployment | Docker Compose, Kubernetes |

## Key Design Decisions

- **Recovery after disconnects**<br>
  The vehicle keeps outgoing batches in a SQLite outbox. The telemetry ingestion service acknowledges a batch only after Kafka stores its records. When the vehicle reconnects, it resends unacknowledged batches.
- **Independent storage and alerting**<br>
  Two Flink jobs consume `telemetry.records` independently. If ClickHouse writes slow down, the alert job can still evaluate vehicle state. The Spring API streams events from `fleet.alerts` to the console over SSE.
- **Selective uploads**<br>
  A vehicle-side trigger preserves MCAP files that overlap the interval from 10 seconds before the event to 20 seconds after it. Operators can also request a specific interval. The vehicle uploads files directly to MinIO. The clip gateway verifies them and publishes their references to Kafka.

[System design](docs/sdd.md) · [Data design](docs/data-design.md) · [Protobuf definitions](contracts/proto/ingest.proto)

## Project Structure

| Module | Responsibility |
|---|---|
| [edge](edge/) | Vehicle collection, MQTT delivery, clip uploads and live video |
| [simulation](simulation/) | Webots simulation, nuScenes replay, and fleet commands |
| [tests](tests/) | Edge unit tests and MQTT, WebRTC, and Webots integration tests |
| [service-signaling](backend/service-signaling/) | SDP and ICE candidate exchange between vehicles and browsers |
| [service-telemetry-ingestion](backend/service-telemetry-ingestion/) | MQTT batch validation, Kafka publishing and storage acknowledgments |
| [service-clip-upload](backend/service-clip-upload/) | Clip uploads, PostgreSQL job tracking, and legacy gRPC ingestion |
| [flink-pipeline](flink-pipeline/) | Validation, deduplication, coordinate transforms, ClickHouse writes, and alert detection |
| [service-api](backend/service-api/) | Vehicle status, trip statistics, clip queries, and real-time alerts |
| [frontend](frontend/) | Maps, signal charts, live video, and sensor replay |
| [infra](infra/) · [k8s](k8s/) | Docker Compose and Kubernetes configuration |

## Running Locally

### Record a Webots drive

Install Python 3.12 and Webots R2025a on macOS. From the repository root, run the following commands to simulate driving, braking, and resuming without downloading a dataset.

```sh
bash simulation/setup-venv.sh
make simulator-demo
make simulator-viewer
```

The demo records six cameras, one LiDAR, and five radars to MCAP. The viewer command converts the recording for browser replay. [Sensor configuration and nuScenes replay](simulation/README.md)

<details>
<summary>Watch live video and save a clip</summary>

In addition to the Python environment above, install JDK 21, Node.js 22.12 or later in the 22.x series, Docker, and Go. The demo uses the gateway JAR, a local MinIO image, and the Docker network named `fleet`.

```sh
simulation/.venv/bin/pip install -r simulation/requirements-live.txt
npm ci --prefix frontend
bash scripts/build-validation-minio.sh
docker network inspect fleet >/dev/null 2>&1 || docker network create fleet
make simulator-live
```

Open the URL printed after `DEMO_READY`. Select **Webots 주행 시작** to start driving, then **라이브 시작** to watch. After at least five seconds, set the duration to five seconds and select **영상 구간 저장**. Download any files you want to keep before stopping the demo, which removes its temporary storage.

`make simulator-live` starts Spring signaling and an ephemeral coturn container. Use `LIVE_UPLINK_BPS=2000000 make simulator-live` and open the same camera in two browsers to trigger MediaMTX handover. With Chrome and Docker, `make live-routing-test` checks P2P, forced TURN and handover without a dataset.

Viewers of the same camera share one H.264 encoder per active quality level. A slow peer can move to a lower resolution independently. Sustained congestion on at least two peers of that camera triggers a switch to MediaMTX. Run `make live-cpu-test` to measure Python process CPU, encode rate and browser FPS for one to three viewers. Run `make live-congestion-test` to limit the shared uplink while both viewers stay connected.

To provide a separate local coturn instance, generate a temporary secret and run the commands below in one shell. Stop the instance with `docker compose --env-file /dev/null -p fleet-live -f infra/live-media-compose.yml --profile turn down`.

```sh
export TURN_SHARED_SECRET="$(openssl rand -hex 32)"
docker compose --env-file /dev/null -p fleet-live -f infra/live-media-compose.yml --profile turn up -d turn
STUN_URL=stun:127.0.0.1:3478 TURN_URL=turn:127.0.0.1:3478 make simulator-live
```

For standalone use, supply the same `SIGNALING_SECRET` (at least 32 characters) to the JAR built by `make signaling-build` and `simulation/scripts/live_control.py`. Pass `--signaling-url http://127.0.0.1:8096` to the controller and vehicle launcher. Configure `--stun-url` and `--turn-url` on the controller. Omitting signaling keeps MediaMTX-only mode. The local setup uses a single signaling instance. Remote use requires HTTPS, operator authentication and a reachable TURN host.

</details>

<details>
<summary>Local infrastructure and application commands</summary>

| Command | Purpose |
|---|---|
| `make up` | Start the local Docker Compose stack |
| `make ch-schema` / `make flink-submit` | Apply the ClickHouse schema, then submit the storage and alert jobs |
| `make certs` / `make gateway` | Generate development certificates and start the local gateway |
| `make api` / `make dashboard` | Start the Spring API and the API-backed console in separate terminals |
| `make down` | Stop the local stack and keep data volumes |

To receive vehicle data, also run the vehicle agent and telemetry ingestion service (`make ingestion`). [All commands](Makefile) · [Kubernetes deployment and vehicle connections](k8s/README.md)

</details>

<details>
<summary>Environment and cloud deployment</summary>

Host applications use Node.js 22 for local configuration. See the [example settings](.env.example). Shell variables take precedence over the root `.env` file. Select an alternative file with `make api FLEET_ENV_FILE=/path/to/file`.

Use `KAFKA_BOOTSTRAP` and `CLICKHOUSE_URL` for the API and gateway. Flink jobs in Compose use `FLINK_KAFKA_BOOTSTRAP` and `FLINK_CLICKHOUSE_URL` with Compose service addresses. Recreate affected containers and resubmit the jobs after changing these values.

The cloud gateway uses `SPRING_PROFILES_ACTIVE=cloud`, `CLIP_DB_URL`, `CLIP_MQTT_URI`, `OBJECT_STORE_BUCKET`, and `OBJECT_STORE_REGION`. S3 uses the default AWS credential chain. Set `OBJECT_STORE_PRESIGN_ENDPOINT` for a separate vehicle-facing HTTPS address. For local MinIO, `make gateway` selects the local profile.

Route `/api/live` and `/api/fleet` to the control service and other `/api` requests to the Spring API. The Vite development proxy uses `VITE_LIVE_API` and `VITE_API` respectively.

In GitHub **Settings → Environments → cloud**, store service addresses, bucket settings, and `ODD_BOUNDS` as variables and database credentials as secrets. [Runtime configuration](.github/workflows/configuration.yml) checks Compose defaults or cloud settings. Supply the same values to the deployment environment.

</details>

## Validation Scope

Local tests use Webots and nuScenes recordings. The mini dataset contains drives from two vehicles. Vehicle counts in replay tests represent concurrent streams. **50–100 simultaneous vehicle connections is a design target.** Throughput on mobile networks, field alert latency, and cloud high availability remain unverified.

[Validation scope](docs/sdd.md#5-검증-범위) · [Data checks](docs/data-design.md#10-검증)

<details>
<summary>Test commands and prerequisites</summary>

The API and gateway use JDK 21, and Flink uses JDK 17. Integration tests require Docker. Vehicle tests use the Python environment above.

```sh
bash scripts/build-validation-minio.sh
FLEET_TEST_MINIO_IMAGE=fleet-minio:RELEASE.2025-04-08T15-41-24Z ./backend/gradlew -p backend clean build
./flink-pipeline/gradlew -p flink-pipeline clean build
make mqtt-test
make mqtt-integration-test
make flink-test
make simulator-test
```

The simulator tests require Webots. For just the Java unit tests, run `./backend/gradlew -p backend test && make flink-test`. The API integration suite (`./backend/gradlew -p backend :service-api:integrationTest`) starts a disposable ClickHouse instance with Testcontainers. To supply your own disposable database, apply [the schema](infra/clickhouse/001-schema.sql) and pass `-PclickhouseTestUrl=jdbc:ch://localhost:8123/fleet`. Never use a shared or production database for these tests.

</details>

## License

[MIT License](LICENSE). The nuScenes dataset is subject to Motional's non-commercial terms and is excluded from this repository.
