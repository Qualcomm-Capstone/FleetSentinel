# FleetSentinel

[한국어](README.md) | [English](README-en.md)

자율주행 차량의 위치와 상태를 실시간으로 관제하고, 이상이 발생한 구간의 주행 신호와 센서 원본을 함께 재생하는 플랫폼입니다.

![Java](https://img.shields.io/badge/Java_21-ED8B00?style=flat-square&logo=openjdk&logoColor=white)
![Python](https://img.shields.io/badge/Python_3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Flink](https://img.shields.io/badge/Apache_Flink-E6526F?style=flat-square&logo=apacheflink&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?style=flat-square&logo=clickhouse&logoColor=black)
![Spring Boot](https://img.shields.io/badge/Spring_Boot_4-6DB33F?style=flat-square&logo=springboot&logoColor=white)
![React](https://img.shields.io/badge/React-61DAFB?style=flat-square&logo=react&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)

## 배경

Qualcomm 기업 연계 캡스톤 [AutoNotify](https://github.com/Qualcomm-Capstone)에서는 차량 한 대의 과속을 실시간으로 탐지했습니다. 최종 발표에서 여러 차량을 관제하려면 데이터를 어떻게 수집하고 저장할지도 설계해야 한다는 피드백을 받았습니다.

[nuScenes mini를 분석한 결과](docs/data-design.md#4-채널별-발생량), 차량 한 대에서 카메라·LiDAR·레이더 원본만 초당 평균 25.89 MiB가 발생했습니다. 차량 수가 늘어날수록 모든 원본을 계속 전송하기는 어렵습니다. FleetSentinel은 평소 관제에 필요한 신호를 골라 보내고, 원본은 차량에 기록해 두었다가 필요한 구간만 업로드합니다.

## 프로젝트 설명

관제자는 지도에서 여러 차량의 위치와 상태를 한눈에 볼 수 있습니다. 차량이 운행 허용 범위(ODD)를 벗어나거나 예고 없이 멈추면 관제 화면에 경보가 뜹니다. 해당 차량의 라이브 영상을 열면 현재 도로 상황도 확인할 수 있습니다.

예를 들어 차량이 갑자기 멈췄다면, 경보 직전의 속도와 조향각을 살펴보고 같은 시간대에 저장된 카메라 영상과 LiDAR 점군을 재생해 차량 앞에 무엇이 있었는지 확인할 수 있습니다. [주행 데이터 재생 화면](docs/data-design.md#1-재생-화면으로-보는-세-가지-데이터)

## 시스템 아키텍처

Spring Boot 애플리케이션은 두 개입니다. 차량 수와 신호 전송 빈도에 따라 부하가 달라지는 수집 서버는 관제 API와 따로 배포합니다. 관제 API를 재시작해도 차량은 수집 서버를 통해 Kafka 저장 확인을 받을 수 있습니다.

`service-api`는 점선 안의 세 도메인을 각각 Gradle 모듈로 구성하고 하나의 Spring Boot JAR로 묶습니다. 세 모듈은 서로 독립적으로 컴파일됩니다. WebRTC 시그널링은 라이브 관제 모듈의 [`live.signaling` 패키지](backend/module-live-control/src/main/java/io/fleetsentinel/api/live/signaling/)에서 처리합니다.

```mermaid
flowchart LR
    Edge["Edge Agent"] <--> Broker["EMQX"]
    Broker <-->|Telemetry / ACK| Ingest["service-telemetry-ingestion"]
    Ingest --> Kafka --> Flink --> CH["ClickHouse"]
    Flink -->|Alerts| Kafka
    subgraph API["service-api · Spring Boot"]
        Query["Queries / Alerts"]
        Live["Live Control<br/>WebRTC Signaling"]
        Clip["Clip Upload"]
    end
    style API stroke-dasharray: 6 4
    Query --> CH
    Kafka -->|Alerts| Query
    UI["Console"] <-->|HTTP / SSE| Query
    UI <--> Live
    Edge <-->|SDP| Live
    Broker <-->|Commands / Status| Live
    Broker <-->|Upload control| Clip
    Clip --> PG["PostgreSQL"]
    Live --> PG
    Edge -->|Presigned HTTPS PUT| Storage["MinIO / S3"]
    Storage -->|Verify| Clip
    Clip -->|SegmentRef| Kafka
```

### 기술 스택

| 구분 | 기술 |
|---|---|
| 차량 수집·통신 | Python 3.12, SQLite, MQTT 5 (EMQX), Protobuf |
| 스트림 처리 | Apache Kafka, Apache Flink |
| 저장소 | ClickHouse, PostgreSQL, MinIO |
| 관제 API·화면 | Java 21, Spring Boot 4, TypeScript, React, MapLibre GL |
| 라이브·재생 | WebRTC, MediaMTX, MCAP, Rerun |
| 실행·배포 | Docker Compose, Kubernetes |

## 핵심 설계

- **전송 중단과 복구**<br>
  차량은 전송할 신호를 SQLite에 보관합니다. Telemetry Ingestion Service가 Kafka 저장을 확인한 뒤 응답하면 해당 배치를 전송 대기 목록에서 지웁니다. 연결이 끊겼다가 복구되면 미확인 배치부터 다시 보냅니다.
- **저장과 경보 처리 분리**<br>
  두 Flink 잡이 Kafka의 `telemetry.records`를 독립적으로 읽습니다. ClickHouse 적재가 지연돼도 경보 잡은 차량 상태를 계속 판정하고, Spring API는 `fleet.alerts`의 경보를 SSE로 전달합니다.
- **센서 원본의 구간 업로드**<br>
  차량 수집기는 이상이 발생한 시점의 10초 전부터 20초 후까지를 기본 보존 구간으로 정하고, 이 구간과 겹치는 MCAP 파일을 보관합니다. 관제자가 구간을 직접 지정할 수도 있습니다. 차량은 파일을 MinIO에 직접 업로드하고, 관제 API의 전용 워커가 파일 크기와 SHA-256을 검증한 뒤 참조를 Kafka에 기록합니다. 전체 파일을 다시 읽는 작업은 인스턴스당 최대 두 건으로 제한합니다.

[시스템 설계](docs/sdd.md) · [데이터 설계](docs/data-design.md) · [Protobuf 메시지 정의](contracts/proto/ingest.proto)

## 프로젝트 구조

| 모듈 | 역할 |
|---|---|
| [edge](edge/README.md) | 차량용 Edge Agent 설치와 실행, MQTT 전송, 클립 업로드, 라이브 송출 |
| [simulation](simulation/) | Webots 시뮬레이션, nuScenes 재생, 관제 명령 처리 |
| [edge/tests](edge/tests/) · [simulation/tests](simulation/tests/) | 차량 수집기 단위 테스트와 MQTT·WebRTC·Webots 통합 테스트 |
| [service-telemetry-ingestion](backend/service-telemetry-ingestion/) | MQTT 배치 검증, Kafka 기록, 저장 ACK 전송 |
| [flink-pipeline](flink-pipeline/) | 신호 검증과 중복 제거, 좌표 변환, ClickHouse 적재, 이상 탐지 |
| [service-api](backend/service-api/) | 관제 API 실행, 도메인 모듈 조합, PostgreSQL 연결과 Flyway 관리 |
| [module-telemetry-query](backend/module-telemetry-query/) | 차량·통계·클립 조회, 경보, 과거 데이터 재생 |
| [module-live-control](backend/module-live-control/) | 시청 세션, WebRTC 연결 협상, 임시 TURN 자격증명 발급, 차량 명령, 실시간 신호, 원본 구간 저장 요청 |
| [module-clip-upload](backend/module-clip-upload/) | 클립 업로드 제어, 파일 검증, Kafka 참조 발행 |
| [common](backend/common/) | Protobuf 메시지, MQTT 인증과 배치 검증 |
| [frontend](frontend/) | 지도, 신호 그래프, 라이브 영상, 센서 데이터 재생 |
| [infra](infra/) · [k8s](k8s/) | Docker Compose와 Kubernetes 배포 설정 |

두 Spring 애플리케이션은 [같은 계층 구조](docs/sdd.md#34-spring-서비스의-계층-구조)를 따릅니다. HTTP 컨트롤러와 메시지 소비자가 애플리케이션 서비스를 호출하고, 서비스는 SQL 실행을 저장소에, Kafka·MQTT 발행을 프로듀서에 맡깁니다. 클립 업로드 요청과 저장 ACK 같은 DTO는 Java `record`로 정의합니다.

## 로컬 실행

### Webots 주행 기록

macOS에 Python 3.12와 Webots R2025a를 설치한 뒤 저장소 루트에서 실행합니다. 별도 주행 데이터 없이 주행·제동·재출발 장면을 기록할 수 있습니다.

```sh
bash simulation/setup-venv.sh
make simulator-demo
make simulator-viewer
```

`make simulator-demo`는 카메라 6대, LiDAR 1대, 레이더 5대의 데이터를 MCAP에 기록합니다. `make simulator-viewer`는 기록을 브라우저에서 재생할 수 있도록 변환합니다. [센서 구성과 nuScenes 재생 방법](simulation/README.md)

<details>
<summary>라이브 영상 시청과 구간 저장</summary>

앞서 만든 Python 환경 외에 JDK 21, Node.js 22.12 이상(22.x), Docker, Go가 필요합니다. 데모는 API와 수집 서버 JAR, 로컬 MinIO 이미지와 Docker의 `fleet` 네트워크를 사용합니다.

```sh
simulation/.venv/bin/pip install -r simulation/requirements-live.txt
npm ci --prefix frontend
bash scripts/build-validation-minio.sh
docker network inspect fleet >/dev/null 2>&1 || docker network create fleet
make simulator-live
```

터미널에 `DEMO_READY`와 함께 표시된 주소를 열고 **Webots 주행 시작** → **라이브 시작**을 누릅니다. 5초 이상 시청한 뒤 저장 구간을 5초로 지정하고 **영상 구간 저장**을 누릅니다. 데모를 종료하면 임시 저장소도 삭제되므로 필요한 파일은 종료 전에 내려받습니다.

`make simulator-live`는 관제 API, MQTT 수집 서버와 임시 coturn을 함께 시작합니다. 기본적으로 직접 연결을 시도하며, `LIVE_UPLINK_BPS=2000000 make simulator-live`로 실행하면 같은 카메라를 두 번째 브라우저에서 열 때 MediaMTX 전환을 확인할 수 있습니다. Chrome과 Docker가 있으면 `make live-routing-test`로 데이터셋 없이 직접 연결, 강제 TURN, 중계 전환을 검증합니다.

같은 카메라의 같은 화질을 보는 시청자끼리 H.264 인코딩 결과를 공유합니다. 한 연결만 느려지면 해당 시청자에게 저화질 영상을 보내고, 같은 카메라의 두 연결 이상에서 혼잡이 지속되면 MediaMTX로 전환합니다.

별도의 로컬 coturn을 지정하려면 새 임시 비밀값을 생성해 같은 셸에서 다음 명령을 실행합니다. 테스트 후 `docker compose --env-file /dev/null -p fleet-live -f infra/live-media-compose.yml --profile turn down`으로 종료합니다.

```sh
export TURN_SHARED_SECRET="$(openssl rand -hex 32)"
docker compose --env-file /dev/null -p fleet-live -f infra/live-media-compose.yml --profile turn up -d turn
STUN_URL=stun:127.0.0.1:3478 TURN_URL=turn:127.0.0.1:3478 make simulator-live
```

데모 없이 실행할 때는 MQTT 인증서를 준비하고 MediaMTX를 시작한 뒤 아래와 같이 관제 API를 실행합니다. 차량의 `--signaling-url`에는 같은 API 주소(`http://127.0.0.1:8080`)를 지정합니다. `LIVE_DIRECT=false`면 MediaMTX만 사용합니다.

라이브 세션과 명령은 클립 작업과 같은 PostgreSQL에 저장합니다. 라이브만 켤 때도 기존 `CLIP_DB_URL`, `CLIP_DB_USERNAME`, `CLIP_DB_PASSWORD`를 사용합니다. 기존 Python 관제 서버의 SQLite 이력은 자동 이전하지 않습니다. 라이브 제어는 한 인스턴스에서만 켜고, 외부 공개 전 운영자 인증과 HTTPS, 브라우저 출처 정책을 구성해야 합니다.

로컬 인프라와 `make mqtt-broker`, `make certs`, `make clip-storage`를 먼저 실행합니다.

```sh
docker compose --env-file /dev/null -p fleet-live -f infra/live-media-compose.yml up -d media
SPRING_PROFILES_ACTIVE=local LIVE_ENABLED=true LIVE_DIRECT=true CLIP_UPLOADS_ENABLED=true make api
```

</details>

<details>
<summary>로컬 인프라와 애플리케이션 실행 명령</summary>

| 명령 | 용도 |
|---|---|
| `make up` | Docker Compose로 로컬 인프라 기동 |
| `make ch-schema` / `make flink-submit` | ClickHouse 스키마 적용 후 Flink 저장·경보 잡 제출 |
| `make mqtt-broker` / `make ingestion` | 개발용 MQTT 인증서와 EMQX 준비 후 수집 서버 실행 |
| `make certs` / `make clip-storage` | 클립 업로드용 HTTPS 인증서 발급과 PostgreSQL·MinIO 프록시 기동 |
| `make api` / `make dashboard` | 별도 터미널에서 Spring API와 API에 연결한 관제 화면 실행 |
| `make down` | 데이터 볼륨을 유지한 채 로컬 인프라 종료 |

각 명령은 해당 구성 요소를 실행합니다. 차량 데이터가 들어오려면 [차량 에이전트](edge/README.md)와 수집 서버(`make ingestion`)도 실행해야 합니다. [전체 명령 목록](Makefile) · [Kubernetes 배포와 차량 연결](k8s/README.md)

</details>

<details>
<summary>환경변수와 클라우드 배포 설정</summary>

기본값은 로컬 실행용입니다. 호스트 앱 실행에는 Node.js 22가 필요합니다. 주소나 자격증명을 변경할 때는 [환경변수 예제](.env.example)를 참고하세요. 셸에서 지정한 값이 루트의 `.env`보다 우선하며, 별도 파일은 `make api FLEET_ENV_FILE=/path/to/file`로 지정합니다.

| 실행 위치 | Kafka 및 ClickHouse 주소 |
|---|---|
| 호스트 API | `KAFKA_BOOTSTRAP`, `CLICKHOUSE_URL`에 호스트 주소 지정 |
| Compose의 Flink 잡 | `FLINK_KAFKA_BOOTSTRAP`, `FLINK_CLICKHOUSE_URL`에 서비스 주소 지정. 변경 후 관련 컨테이너 갱신과 잡 재제출 필요 |
| 클라우드 | `KAFKA_BOOTSTRAP`, `CLICKHOUSE_URL`과 자격증명을 주입. Kubernetes에서는 ConfigMap과 Secret 사용 |

클라우드 API에서는 `CLIP_UPLOADS_ENABLED=true`로 클립 기능을 켜고 `CLIP_DB_URL`, `MQTT_URI`, `OBJECT_STORE_BUCKET`, `OBJECT_STORE_REGION`을 지정합니다. 라이브와 클립은 같은 MQTT 브로커를 사용하며 기존 `CLIP_MQTT_URI`가 있으면 클립 연결에 우선 적용합니다. S3는 기본 AWS 자격증명 체인을 사용합니다. 차량용 HTTPS 주소가 따로 있으면 `OBJECT_STORE_PRESIGN_ENDPOINT`를 설정합니다.

`/api` 전체를 관제 API에 연결합니다. Vite는 기본적으로 `VITE_API`를 사용합니다. 차량의 시그널링 경로는 같은 서버의 `GET /offers`, `POST /answers`입니다. `/internal/live/media-auth`는 MediaMTX만 접근하도록 제한합니다.

GitHub **Settings → Environments → cloud**에서 접속 주소, 버킷 설정, `ODD_BOUNDS`는 Variables에, DB 사용자 이름과 비밀번호는 Secrets에 등록합니다. [Runtime configuration](.github/workflows/configuration.yml)을 수동으로 실행하면 `local`은 Compose 기본값을, `cloud`는 설정 누락과 localhost 사용 여부를 검사합니다. 실제 배포 환경에도 같은 값을 주입해야 합니다.

</details>

## 검증 범위

Webots 시뮬레이션과 nuScenes 주행 기록을 사용해 로컬에서 검증했습니다. nuScenes mini의 원천 차량은 2대이며, 재생 실험에서 차량 수는 동시 스트림 수를 뜻합니다. **차량 50~100대 동시 접속은 설계 목표**입니다. 실차 통신망에서의 처리량, 경보 지연과 클라우드 고가용성은 아직 검증하지 않았습니다.

[검증 항목과 한계](docs/sdd.md#5-검증-범위) · [데이터 검증 결과](docs/data-design.md#10-검증)

<details>
<summary>테스트 명령과 실행 조건</summary>

Java 모듈은 JDK 21(API·수집 서버)과 JDK 17(Flink)을 사용합니다. 통합 테스트에는 Docker가 필요합니다. 차량 수집 테스트는 앞에서 구성한 Python 환경을 사용합니다.

`./backend/gradlew -p backend :module-live-control:test`는 시그널링을 포함한 라이브 관제 단위 테스트를 실행합니다. `:service-api:check`는 세 도메인 모듈과 통합 API를 함께 검증합니다.

```sh
bash scripts/build-validation-minio.sh
FLEET_TEST_MINIO_IMAGE=fleet-minio:RELEASE.2025-04-08T15-41-24Z ./backend/gradlew -p backend clean build
./flink-pipeline/gradlew -p flink-pipeline clean build
make mqtt-test
make mqtt-integration-test
make live-camera-unit
make live-routing-test
make live-upload-test
make flink-test
make simulator-test
```

`make simulator-test`에는 Webots가 필요합니다. 조회 모듈의 통합 테스트(`./backend/gradlew -p backend :module-telemetry-query:integrationTest`)는 Testcontainers로 임시 ClickHouse 인스턴스를 생성합니다. 외부 DB를 지정할 때는 테스트 전용 인스턴스를 사용하세요.

</details>

## 라이선스

[MIT License](LICENSE). nuScenes 데이터는 Motional의 비상업 라이선스를 따르며 저장소에 포함하지 않습니다.
