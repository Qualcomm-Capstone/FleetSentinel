# FleetSentinel

[한국어](README.md) | [English](README-en.md)

An autonomous-driving platform for ingesting vehicle signals and sensor files and viewing abnormal
states in a fleet console.

![Java](https://img.shields.io/badge/Java_21-ED8B00?style=flat-square&logo=openjdk&logoColor=white)
![Python](https://img.shields.io/badge/Python_3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Flink](https://img.shields.io/badge/Apache_Flink-E6526F?style=flat-square&logo=apacheflink&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?style=flat-square&logo=clickhouse&logoColor=black)
![Spring Boot](https://img.shields.io/badge/Spring_Boot_4-6DB33F?style=flat-square&logo=springboot&logoColor=white)
![React](https://img.shields.io/badge/React-61DAFB?style=flat-square&logo=react&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)

Docs (Korean): [System Design](docs/sdd.md) · [Data Design](docs/data-design.md)

## Background

This project started from the real-time speeding detection work in [AutoNotify](https://github.com/Qualcomm-Capstone),
a Qualcomm-sponsored capstone. Feedback from the final presentation was that scaling a single-vehicle
demo to a fleet requires separate designs for ingestion, storage, and operations.

## The Problem

Data from a single autonomous vehicle includes **signals** (CAN, IMU, steering), **object metadata**
(3D boxes, tracks), and **raw sensors** (6 cameras, LiDAR, 5 radars).

These data types have different transfer sizes and message rates, so they use separate paths.

1. In nuScenes mini, raw sensor files total 25.89 MiB/s and vehicle signals produce about 1,308 records/s.
2. Continuous raw uploads increase network and cloud costs; event- and request-based uploads limit the selected data.

The nuScenes mini sample comes from **two vehicles**, with continuous stretches of up to about
20 seconds. In replay tests, **N vehicles means N concurrent streams**. FleetSentinel is designed
for **50–100 concurrently connected vehicles**. Capacity at that scale remains unverified.

Measured figures (rates, sizes, formats, and per-channel detail) are listed in [Data Design](docs/data-design.md).

## Architecture

The current path is selective collection → SQLite outbox → MQTT → bridge → Kafka.
MQTT also carries collection policies, clip requests and command results. Existing gRPC Ingest remains available.
Raw clips use mTLS MQTT control and presigned HTTPS multipart upload.
See [System Design](docs/sdd.md) for the current architecture. Cloud HA and fleet-scale capacity are not yet validated.

Signals and object metadata go through Kafka and Flink. Raw sensor files go to object storage, with
references recorded in Kafka. ClickHouse's clip catalog connects the two paths.

The upload server persists jobs and a reference outbox in shared PostgreSQL. It returns `COMPLETED` after
object size/SHA-256 verification and a durable record of the reference's Kafka ACK. The vehicle saves that
receipt before releasing the file's retention pin. Vehicle anomaly inputs and an operator CLI select clips;
hardware drivers and automatic clip requests from Flink alerts remain outside this implementation.

## Key Design Decisions

| Problem | Solution |
|---|---|
| Raw sensor data at 25.89 MiB/s | **Claim-Check** — references on the bus, payloads in storage |
| Continuous raw-upload cost | **Event/request-based clips** — 10 seconds before and 20 seconds after an event |
| Interrupted raw uploads | **MQTT upload jobs + shared PostgreSQL outbox** — release local pins after object verification and reference Kafka ACK |
| Recovery after an interrupted upload | **MQTT + SQLite outbox + application ACK**, with legacy gRPC WAL/CACK retained |
| Sensor rates span hundreds-fold | **Three timestamps** + keyframe synchronization anchor |
| Coordinates are not lat/lon | **Official-origin ENU→WGS84 conversion** |
| Raw logs must replay standalone | **MCAP with embedded calibration** |
| Duplicate delivery and gap detection | **Kafka storage acknowledgement + stable record identity and deduplication** ([design](docs/sdd.md)) |
| ODD exits must be visible immediately | **Flink keyed state/timer → Kafka alert → API SSE** |
| Operators need the source around an alert | **Clip catalog `blob_uri` → object-storage replay** |

## Stack

| Layer | Technology | Role |
|---|---|---|
| Vehicle communication | MQTT 5 · SQLite | Selective reporting, commands and durable unacknowledged uploads |
| Ingest and buffering | Apache Kafka | Buffers vehicle records, fans them out to processing and storage, and supports replay |
| Stream processing | Apache Flink | Maintains per-vehicle state for deduplication, validation, coordinate conversion, and ODD detection |
| Raw storage | Object storage + MCAP | Stores large sensor clips as files for later replay |
| Raw upload control | MQTT · PostgreSQL · JPA · Flyway | MQTT mTLS and topic ACLs; durable jobs, reference outbox and completion receipts |
| Time-series storage | ClickHouse | Stores and queries signals, object metadata, and the clip catalog |
| API | Spring Boot | Exposes ClickHouse queries and Kafka alerts through REST and SSE |
| Console | React · MapLibre GL · uPlot · Rerun | Shows vehicle positions, signals, alerts, and sensor clips |

Signals and object metadata go through Kafka, Flink, and ClickHouse. Raw sensor files go to object
storage. The two paths are connected by the clip ID and `blob_uri`.

## Known Limitations

Current scope and limitations are listed in [SDD §4.2](docs/sdd.md#42-한계와-운영-전-검증-항목).

- **Not live monitoring.** nuScenes replay reproduces bandwidth, cadence, and format, but there is no real-vehicle integration.
- **Recovery is locally tested.** Legacy gRPC WAL and MQTT SQLite outbox have separate contracts. Real-device power loss, disk failures and inputs not yet durably accepted need additional validation.
- **The console uses a mock stream by default.** `make dashboard` connects it to the real API, but Kafka→Flink→API latency and recovery have not been measured end to end.
- **The source is 2 vehicles with a 20-second continuity ceiling.** "N vehicles" means N concurrent streams, not N distinct real vehicles.
- **Cloud HA is unverified.** Kafka broker-level failover was tested on one host; MQTT uses a single local broker. Host/zone failures and mass reconnection remain open.
- **Raw retention is capacity-limited.** Selected files are retained until upload completion is confirmed. A full spool blocks new raw input. The general MQTT collector defaults to a 1-hour retention limit and a 128 GiB spool. The nuScenes replay and Webots demo default to 2 GiB.
- **3D boxes come from nuScenes annotations.** They are not produced by the vehicle and are used only to show surrounding objects in the dashboard.
- **Radar payloads unparsed** — `.pcd` files are stored in MCAP but not decoded or visualized.

## Layout

```
FleetSentinel/
├── frontend/         # (React) ops console — map, time series, clip search, sensor replay
├── exploration/      # (Python) MQTT, raw recording/retention, MQTT upload control and data tools
├── gateway/          # (Java) MQTT raw upload control, PostgreSQL outbox and legacy gRPC Ingest
├── flink-pipeline/   # (Java) dedup, validation, coordinate derivation, ODD detection
├── infra/            # docker-compose (Kafka ×3, Flink, ClickHouse, PostgreSQL, MinIO)
├── scripts/          # infra smoke tests · Kafka HA demo
└── docs/             # design documents
```

## Validation

With JDK 21, JDK 17 and Docker available, run `./gradlew clean build` at the repository root to test and
package all three Java modules, including gateway and ClickHouse integration tests. Gradle is pinned by the Wrapper.
API/gateway use Java 21; Flink uses Java 17. JARs are generated under each module's `build/libs/`.

`./gradlew :api:integrationTest` provisions a disposable ClickHouse using Testcontainers and applies the schema.
To use an external disposable database, initialize it with `infra/clickhouse/001-schema.sql` and pass
`-PclickhouseTestUrl=jdbc:ch://localhost:8123/fleet`. Never point these tests at a shared or production database.
For fast unit tests, run `./gradlew :api:test :gateway:test :flink-pipeline:test`.

The gateway defaults to the AWS credential chain, including IAM roles. Select local MinIO with
`--spring.profiles.active=local` (already used by `make gateway`). Explicit static keys require
`fleetsentinel.object-store.credentials-mode=static`.

MQTT clip control requires shared PostgreSQL and MQTT mTLS; management uses port 8082.
Flyway applies the database schema. Object transfers also use HTTPS, with the vehicle certificate presented only
to the MQTT broker. The clip REST endpoints have been removed. Raw files rotate at 10 seconds or 256 MiB. A single upload worker sends selected
files in 16-MiB parts at up to 4 MiB/s. Retire legacy SegmentUpload after draining pending uploads and references;
keep gRPC Ingest. See [System Design](docs/sdd.md) for rollout, rollback and multipart cleanup requirements.

Use `make mqtt-test` for collection policy, durability, ACK and command tests,
`make mqtt-integration-test` for real MQTT/Kafka/ClickHouse integration,
and `make flink-test` for Flink regressions.

Python dependencies and installation constraints are listed in [exploration](exploration/README.md).
See [SDD §6](docs/sdd.md#6-관측과-검증) for validation scope and limitations.

## License

[MIT License](LICENSE). nuScenes data is subject to Motional's non-commercial terms and is not included in this repository.
