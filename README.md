# FleetSentinel

[한국어](README.md) | [English](README-en.md)

자율주행 차량에서 발생하는 신호와 센서 원본을 수집하고, 이상 상태와 관련 구간을
관제 화면에서 확인하는 플랫폼입니다.

![Java](https://img.shields.io/badge/Java_21-ED8B00?style=flat-square&logo=openjdk&logoColor=white)
![Python](https://img.shields.io/badge/Python_3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Flink](https://img.shields.io/badge/Apache_Flink-E6526F?style=flat-square&logo=apacheflink&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?style=flat-square&logo=clickhouse&logoColor=black)
![Spring Boot](https://img.shields.io/badge/Spring_Boot_4-6DB33F?style=flat-square&logo=springboot&logoColor=white)
![React](https://img.shields.io/badge/React-61DAFB?style=flat-square&logo=react&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)

문서: [시스템 설계](docs/sdd.md) · [데이터 설계](docs/data-design.md)

## 배경

Qualcomm 기업 연계 캡스톤 [AutoNotify](https://github.com/Qualcomm-Capstone)의 실시간 과속
탐지 프로젝트에서 출발했습니다. 단일 차량의 이벤트 탐지를 fleet 규모로 확장하려면 수집,
저장, 운영을 별도로 설계해야 한다는 피드백을 받아 현재 구조로 확장했습니다.

## 이 프로젝트가 푸는 문제

자율주행 차량의 데이터는 **신호**(CAN·IMU·조향), **객체 메타데이터**(3D 박스·트랙),
**원시 센서**(카메라 6대·LiDAR·레이더 5대)로 나뉩니다.

세 데이터는 전송량과 메시지 수가 달라 같은 경로로 처리하기 어렵습니다.

1. nuScenes mini에서 원시 센서 파일은 초당 25.89 MiB, 차량 신호는 초당 약 1,308건 발생합니다.
2. 원본 연속 업로드는 무선망과 클라우드 비용 부담이 큽니다. 실제 통신망의 수용량을 단정하지 않고 사건·요청 구간을 선택해 업로드합니다.

nuScenes mini 표본은 차량 2대에서 수집됐고 연속 구간은 최대 약 20초입니다. 재생 실험에서
**차량 N대**는 동시 스트림 N개를 뜻합니다. FleetSentinel은 **차량 50~100대 동시 접속**을
설계 기준으로 삼으며, 이 규모의 수용량은 아직 검증하지 않았습니다.

실측 수치(Hz·크기·형식·채널별 상세)는 [데이터 설계](docs/data-design.md)에 정리했습니다.

## 로컬 시뮬레이션

기본 시뮬레이터는 **Webots R2025a**입니다. 카메라 6대(1600×900, 12Hz),
32채널 LiDAR 1대(20Hz), Radar 5대(13Hz), GPS·IMU를 사용합니다.
nuScenes의 센서 구성과 명목 주기를 참고한 합성 장면이며 실측 데이터와 구분합니다.

```sh
make simulator-demo        # 실제 Webots → 원본 MCAP
make simulator-test        # 센서·좌표·주기·주행/제동·독립 재생 검증
make simulator-viewer      # /replay.html에서 볼 RRD 준비
make simulator-live NODE=/설치된/Node22/bin/node  # Webots → WebRTC·MediaMTX·구간 저장
```

자세한 실행·센서 차이·시간 계약은 [Webots 문서](exploration/README.md#webots-nuscenes-기준-센서-구성)를 참고합니다.
기존 nuScenes 파일은 회귀 검증에 사용합니다.

## 실행 환경 설정

별도 설정 없이 `make up`, `make gateway`, `make api`, `make dashboard`를 실행하면 로컬 주소를 사용합니다. Make로 실행하는 호스트 앱에는 Node.js 22가 필요합니다. 주소나 자격증명을 바꿀 때는 [환경변수 예제](.env.example)를 루트의 `.env`로 복사해 필요한 값만 수정합니다. 이미 내보낸 환경변수가 파일보다 우선합니다. 다른 파일을 선택할 때는 `make api FLEET_ENV_FILE=/path/to/file`처럼 지정합니다.

| 실행 위치 | Kafka 및 ClickHouse 주소 |
|---|---|
| 호스트 API·게이트웨이 | `KAFKA_BOOTSTRAP`, `CLICKHOUSE_URL`. 기본값은 호스트의 localhost 포트입니다. |
| Compose 안에서 제출하는 Flink 잡 | `FLINK_KAFKA_BOOTSTRAP`, `FLINK_CLICKHOUSE_URL`. 기본값은 Compose 서비스 주소입니다. 설정 변경 후 관련 컨테이너를 갱신하고 잡을 다시 제출합니다. |
| 클라우드에서 실행하는 API·게이트웨이·Flink | 실행 환경에 `KAFKA_BOOTSTRAP`, `CLICKHOUSE_URL`과 필요한 자격증명을 주입합니다. Kubernetes에서는 ConfigMap과 Secret을 사용합니다. |

클라우드 게이트웨이는 `SPRING_PROFILES_ACTIVE=cloud`로 실행하고 `CLIP_DB_URL`, `CLIP_MQTT_URI`, `OBJECT_STORE_BUCKET`, `OBJECT_STORE_REGION`을 배포 환경에 맞춰 설정합니다. S3는 기본 AWS 자격증명 체인을 사용합니다. 차량에 별도 HTTPS 주소를 제공할 때는 `OBJECT_STORE_PRESIGN_ENDPOINT`를 지정합니다. 정적 대시보드 배포에서는 프록시나 Ingress가 `/api`를 API에, `/api/live`와 `/api/fleet`을 관제 서비스에 연결합니다. `VITE_API`와 `VITE_LIVE_API`는 Vite 개발 프록시의 대상입니다.

GitHub의 **Settings → Environments → cloud**에 접속 주소, 버킷 설정, `ODD_BOUNDS`는 Variables로, DB 사용자 이름과 비밀번호는 Secrets로 등록합니다. [Runtime configuration](.github/workflows/configuration.yml)을 수동으로 실행하면 `local`은 Compose 기본값을, `cloud`는 설정 누락과 localhost 사용 여부를 검사합니다. 같은 이름의 값을 실제 클라우드 서비스에도 주입합니다.

## 시스템 아키텍처

신호 경로는 **선택적 수집 → SQLite outbox → MQTT → bridge → Kafka**이며 기존 gRPC Ingest도 유지합니다.
새 신호·인지 레코드, 클립 참조, DLQ, 분석용 MCAP 컨텍스트는 [공통 Protobuf 정의](gateway/src/main/proto/ingest.proto)를 사용합니다.
하행 정책·클립 요청과 적용 결과는 MQTT로 주고받습니다. 원본 파일은 차량에서 사건·요청 구간을
선택한 뒤 MQTT 제어와 presigned HTTPS로 업로드합니다. 로컬 구현 단계이며 클라우드 HA·대규모 접속은 검증 전입니다.
[현재 SDD](docs/sdd.md)에서 구성도와 계층별 책임을 확인할 수 있습니다.

신호와 객체 메타데이터는 Kafka를 거쳐 처리하고, 원본 센서 파일은 오브젝트 스토리지에
저장합니다. Kafka에는 원본 파일의 참조만 기록하고, ClickHouse의 클립 카탈로그에서 두 경로를
연결합니다.

원본 업로드 서버는 공유 PostgreSQL에 작업과 참조 outbox를 보존합니다. 객체 크기·SHA-256 검증과
참조의 Kafka ACK가 영속 기록된 `COMPLETED` 결과를 차량이 저장한 뒤 원본 파일의 pin을 해제합니다.
원본 트리거는 차량의 이상 입력과 운영자 CLI이며, 실차 센서 드라이버와 Flink 경보의 자동 원본 요청은 후속 범위입니다.

## 핵심 설계 결정

| 문제 | 해결 |
|---|---|
| 원시 센서 발생량 25.89 MiB/s | **Claim-Check** — 참조만 버스로, 원본은 스토리지로 |
| 원본 연속 업로드의 비용 | **사건·요청 구간 선택** — 기본 사건 전 10초·후 20초 |
| 원본 업로드 중 장애 | **MQTT 업로드 작업 + 공유 PostgreSQL outbox** — 객체 검증·참조 Kafka ACK 후 차량 pin 해제 |
| 평시 전량 전송의 처리·저장 비용 | **상황·센서별 선택적 전송 + 크기 제한 배칭** ([수집·전송 설계](docs/sdd.md#411-채널별-선택과-배치-전송)) |
| 메시지 전송 중단 후 복구 | **MQTT + SQLite outbox + application ACK**, 기존 gRPC WAL/CACK 유지 |
| 센서 주기가 채널마다 수백 배 다름 | **타임스탬프 3종** + 키프레임 동기화 앵커 |
| 좌표가 위경도가 아님 | **공식 원점 기반 ENU→WGS84** ([좌표 계약](docs/data-design.md#7-좌표-계약)) |
| 원본이 그 자체로 재생돼야 함 | **MCAP + 캘리브레이션 내장** |
| 중복 전송과 누락 확인 | **Kafka 저장 확인 + 레코드 식별·dedup·대사** — MQTT 배치 ACK와 기존 gRPC CACK 구분 ([SDD](docs/sdd.md)) |
| ODD 이탈을 바로 확인 | **Flink keyed state/timer → Kafka alert → API SSE** |
| 경보 발생 구간의 원본 확인 | **클립 카탈로그의 `blob_uri` → 오브젝트 스토리지 원본 재생** |

## 기술 스택

| 계층 | 기술 | 역할 |
|---|---|---|
| 차량 통신·보존 | MQTT 5 · SQLite | 선택적 전송·하행 명령·미확인 데이터 보존. 기존 gRPC WAL/CACK 경로도 유지 |
| 수집·버퍼링 | Apache Kafka | 차량 레코드를 받아 처리와 저장으로 분기하고, 장애 시 재처리할 수 있게 보관 |
| 스트림 처리 | Apache Flink | 차량별 상태를 유지하면서 중복 제거, 검증, 좌표 변환, ODD 이탈 감지 |
| 원본 저장 | 오브젝트 스토리지 + MCAP | 용량이 큰 센서 클립을 파일로 저장하고 API에서 다시 재생 |
| 원본 업로드 제어 | MQTT · PostgreSQL · JPA · Flyway | MQTT mTLS·토픽 ACL, 영속 작업·참조 outbox·완료 상태 관리 |
| 시계열 저장 | ClickHouse | 신호·객체 메타데이터와 클립 카탈로그를 저장하고 조회 |
| API | Spring Boot | ClickHouse 조회와 Kafka 알림을 REST·SSE로 제공 |
| 관제 화면 | React · MapLibre GL · uPlot · Rerun | 차량 위치, 신호, 알림, 센서 클립을 한 화면에서 확인 |

신호와 객체 메타데이터는 Kafka·Flink·ClickHouse를 거치고, 원본 센서 파일은 오브젝트
스토리지에 저장합니다. 두 경로는 클립 ID와 `blob_uri`로 연결합니다.

## 알려진 한계

현재 범위와 한계는 [SDD 검증 범위](docs/sdd.md#5-검증-범위)에 정리했습니다.

- **실차량 연동은 없습니다.** 라이브 데모는 Webots가 생성한 카메라를 사용하며, nuScenes 기록 재생은 별도 회귀 경로입니다. 모든 센서를 켠 실행이 벽시계 실시간 속도를 만족하는지는 측정값으로 판단합니다.
- **차량 측 보존·복구는 로컬에서 검증했습니다.** 기존 gRPC WAL과 새 MQTT SQLite outbox는 서로 다른 계약입니다. 실제 기기의 전원 손실·디스크 고장·용량 포화 후 미수용 데이터까지 보장하지 않습니다.
- **대시보드는 기본 실행에서 목업 스트림을 씁니다.** `make dashboard`는 실 API에 연결되지만 Kafka→Flink→API 종단 지연과 복구는 아직 측정하지 않았습니다.
- **원천이 차량 2대이고 연속 구간이 20초입니다.** "N대"는 동시 스트림 N개이며 실차량 N대가 아닙니다.
- **클라우드 HA는 미검증입니다.** 기존 Kafka 검증은 단일 호스트의 broker-level failover이며 MQTT는 로컬 단일 브로커입니다. 호스트·존 장애와 대규모 재접속 검증은 남아 있습니다.
- **원본 보존은 장치 용량에 제한됩니다.** 선택된 미확인 파일은 업로드 완료를 확인할 때까지 보존하며, spool이 가득 차면 새 원본 수용을 중단합니다. 일반 MQTT 수집기의 기본 보존 한도는 1시간·128 GiB이며, nuScenes 재생과 Webots 데모의 기본 용량은 2 GiB입니다.
- **3D 박스는 nuScenes 주석입니다.** 대시보드가 재생하는 객체 위치는 차량에서 계산한 값이 아니며 관제 화면의 주변 상황 표시에만 사용합니다.
- **레이더 페이로드 미해석** — `.pcd`를 MCAP에 싣기만 하고 파싱·시각화는 미구현입니다.

## 프로젝트 구조

```
FleetSentinel/
├── frontend/         # (React) 관제 대시보드 — 지도·시계열·클립 검색·센서 재생
├── exploration/      # (Python) 수집·MQTT·원본 기록/보존·MQTT 업로드 제어 + 데이터 도구
├── gateway/          # (Java) MQTT 원본 업로드 제어·PostgreSQL outbox·기존 gRPC 수집
├── flink-pipeline/   # (Java) dedup·검증·좌표 파생·ODD 이탈 판정
├── infra/            # docker-compose (Kafka ×3 · Flink · ClickHouse · PostgreSQL · MinIO)
├── scripts/          # 인프라 스모크 · Kafka HA 데모
└── docs/             # 설계 문서
```

## 설계 문서

| 문서 | 무엇이 있는가 |
|---|---|
| [`docs/sdd.md`](docs/sdd.md) | 입력 데이터, 요구사항, 수집·Flink 처리·관제 아키텍처와 핵심 설계 결정 |
| [`docs/data-design.md`](docs/data-design.md) | 실측 수치·필드 계약·시간/좌표 계약 |
| [`k8s/README.md`](k8s/README.md) | 로컬 Kubernetes 배포와 인증서·접속 설정 |

## 라이선스

[MIT License](LICENSE). nuScenes 데이터는 Motional의 비상업 라이선스를 따르며 본 저장소에 포함하지 않습니다.
