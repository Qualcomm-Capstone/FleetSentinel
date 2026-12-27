# FleetSentinel 시스템 설계

FleetSentinel은 차량의 현재 위치와 상태를 관제하고, 이상이 발생한 시간대의 신호와 센서 원본을 조사하는 시스템이다. 차량은 평상시에 관제에 필요한 신호를 골라 보내고 대용량 원본은 차량에 기록한다. 서버는 수신한 신호로 이상을 판정하고, 관제 화면에 경보·라이브 영상·사건 기록을 연결한다.

## 1. 입력 데이터

| 입력 | 확인하는 것 |
|---|---|
| nuScenes (공개 주행 데이터) | 실제 주행의 CAN 신호, 차량 자세, 객체 주석과 센서 원본을 재생해 수집한 값과 시간축이 저장과 재생에 이어지는지 확인한다. |
| Webots (시뮬레이터) | 카메라·LiDAR·레이더·GPS·IMU로 가상 주행을 만들어 수집부터 라이브 시청과 원본 저장까지 확인한다. |
| JSONL·MCAP (파일 입력) | 같은 입력을 반복 재생해 수집 정책, 명령 처리, 장애 후 복구를 확인한다. |

| 데이터 | 예시 | 활용 |
|---|---|---|
| 차량 신호 | 위치·속도·조향·제동·센서 상태 | 현재 위치와 상태, 이상 탐지, 운행 통계 |
| 객체 메타데이터 | 주변 객체의 위치·크기·방향·분류 | 사건 시간대의 주행 상황 재구성 |
| 센서 원본 | 카메라 프레임, LiDAR·레이더 점군 | 라이브 영상과 사건 구간 재생 |

nuScenes mini 10장면의 원본 크기를 전체 주행 구간 196.5초로 나누면 초당 약 26 MiB다. 차량 통신량을 줄이기 위해 신호는 보고 빈도를 조절하고 원본은 필요한 구간만 올린다. [채널별 발생량](data-design.md#4-채널별-발생량)

## 2. 요구사항

### 2.1 기능 요구사항

| ID | 요구사항 |
|---|---|
| F1 | 평상시와 집중 관찰에 맞춰 차량·채널별 보고 주기와 수집 대상을 조정한다. |
| F2 | 이상이 발생했거나 관제자가 요청한 시간대의 신호와 센서 원본을 찾아 재생한다. |
| F3 | 차량 상태의 이상 시작과 복귀를 판단하고, 늦게 도착한 이력은 사건 조사에 사용한다. |
| F4 | 지도에서 차량 상태를 확인하고, 경보를 받은 뒤 라이브 시청과 사건 기록 조회로 이어갈 수 있다. |
| F5 | 수집 정책 변경, 이력·원본 요청, 라이브 송출 명령을 전달하고 차량의 적용·거절·만료를 확인한다. |

### 2.2 비기능 요구사항

| ID | 요구사항 |
|---|---|
| N1 | 차량 저장에 성공한 전송 대상은 서버 저장 확인까지 보존하고, 연결이 끊기면 이어 보낸다. 재전송으로 들어온 중복은 안정적인 식별자로 처리한다. |
| N2 | 평상시 차량 통신량과 서버 적재량을 제한한다. 저장 지연 중에도 경보 판정을 계속한다. |
| N3 | 차량 50~100대 동시 접속을 설계 기준으로 삼는다. 조회 p99 300 ms 미만을 목표로 두고 경보·전송·라이브 지연은 구간별로 측정한다. |
| N4 | 차량 연결은 mTLS로 인증하고 차량별 토픽 권한을 적용한다. |

## 3. 시스템 아키텍처

Spring Boot 애플리케이션은 두 개다. 차량이 신호를 보내고 저장 확인을 받는 경로는 관제 API를 거치지 않는다. 관제 API를 재시작하는 동안에도 EMQX와 Kafka가 정상이라면 수집과 저장 확인은 계속된다.

```mermaid
flowchart LR
    EDGE["차량"] <--> MQTT["EMQX"]
    MQTT <-->|신호 · 객체 배치와 저장 ACK| INGEST["service-telemetry-ingestion<br/>Spring Boot"]
    INGEST --> KAFKA["Kafka · telemetry.records"]
    subgraph API["service-api · Spring Boot"]
        QUERY["차량 · 통계 조회와 경보"]
        LIVE["라이브 관제<br/>시청 세션 · WebRTC 시그널링 · 구간 저장 요청"]
        CLIP["클립 업로드 제어 · 검증"]
    end
    style API stroke-dasharray: 6 4
    EDGE <-->|SDP| LIVE
    MQTT <-->|명령 · 결과 · 실시간 신호| LIVE
    MQTT <-->|업로드 요청 · 응답| CLIP
    CLIP -->|검증된 원본 참조| KAFKA
    CLIP --> PG["PostgreSQL"]
    LIVE --> PG
    UI["관제 화면"] <-->|REST · SSE| QUERY
    UI <-->|시청 · 저장| LIVE
```

| 배포 단위 | 부하를 결정하는 요인 | 운영 기준 |
|---|---|---|
| [`service-telemetry-ingestion`](../backend/service-telemetry-ingestion) | 차량 수, 채널 수, 보고 주기, 재전송량 | 배치 처리량과 Kafka 저장 확인 지연을 보고 수집 자원을 조정한다. |
| [`service-api`](../backend/service-api) | 동시 조회·시청자 수, 실시간 신호량, 검증할 원본의 크기 | 조회 지연과 검증 워커 사용량을 함께 본다. 시청 세션과 진행 중인 협상은 한 인스턴스가 맡는다. |

관제 API는 [세 개의 Gradle 라이브러리 모듈](../backend/settings.gradle)을 [실행 모듈](../backend/service-api/build.gradle)에서 조합하는 모듈러 모놀리스다. [조회·경보](../backend/module-telemetry-query/), [라이브 관제](../backend/module-live-control/), [클립 업로드](../backend/module-clip-upload/) 사이에는 컴파일 의존성이 없다. 라이브 관제 모듈의 [`live.signaling` 패키지](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/signaling/)가 WebRTC 연결 협상과 임시 TURN 자격증명 발급을 담당한다. 라이브 관제, 클립 업로드, 수집 서버가 사용하는 MQTT 인증과 Protobuf 메시지는 [공통 라이브러리](../backend/common/)에 둔다.

수집 서비스는 EMQX 공유 구독을 사용한다. 여러 인스턴스에서 동시에 수신하려면 각 연결에 고유한 MQTT 클라이언트 ID가 필요하다.

관제 API는 라이브 세션과 차량 명령, 클립 작업을 같은 PostgreSQL 연결 풀로 처리한다. 진행 중인 SDP 교환은 메모리에 있고 MQTT 명령은 하나의 `command-service` 연결이 담당하므로 라이브 제어는 한 인스턴스에서만 켠다.

기본 [API 설정](../backend/service-api/src/main/resources/application.yml)에서는 라이브와 클립 기능을 꺼 둔다. 라이브 관제는 `LIVE_ENABLED=true`, WebRTC 직접 연결은 추가로 `LIVE_DIRECT=true`, 클립 업로드는 `CLIP_UPLOADS_ENABLED=true`로 켠다.

라이브 데모는 Actuator의 `/actuator/health/liveMqtt`에서 MQTT 연결과 구독 완료를 확인한다. 데모에서만 구성 요소별 상태를 노출한다. 직접 연결을 끄면 API는 TURN 설정을 검사하지 않고 차량용 `/offers`와 `/answers`를 등록하지 않는다.

### 3.1 차량 데이터 수집

```mermaid
flowchart TD
    EDGE["차량 수집기"] -->|신호 · 객체| OUTBOX["SQLite 이력 · outbox"]
    OUTBOX --> MQTT["EMQX"]
    MQTT --> INGEST["service-telemetry-ingestion"]
    INGEST --> KAFKA["Kafka"]
    INGEST -->|저장 ACK| MQTT
    MQTT -->|저장 ACK| OUTBOX
    EDGE -->|센서 원본| MCAP["차량 MCAP"]
    MQTT <-->|작업 상태 · 파트별 서명 URL| REF["service-api · 클립 모듈"]
    MCAP -->|선택한 파일 · HTTPS| OBJ["S3 · 로컬 MinIO"]
    OBJ -->|완성 객체 읽기| REF
    REF -->|파일 참조| KAFKA
```

차량 수집기는 신호·객체를 SQLite에 기록하고, 정책에 따라 전송할 관측을 outbox에 넣는다. 차량은 MQTT 연결 하나로 배치를 보내고 명령을 받는다. EMQX가 차량별 토픽·구독·세션을 관리한다. [차량 데이터 수집과 재생](../simulation/README.md)

### 3.2 실시간 데이터 처리

```mermaid
flowchart TD
    KAFKA["Kafka · telemetry.records"] --> STORE["Flink 저장 잡"]
    KAFKA --> ALERT["Flink 경보 잡"]
    STORE --> CH["ClickHouse · 신호 · 객체 · 원본 참조"]
    STORE --> DLQ["Kafka · telemetry.dlq"]
    ALERT --> EVENTS["Kafka · fleet.alerts"]
```

저장 잡은 입력을 검증하고 조회할 데이터와 실패 레코드를 나눈다. 경보 잡은 현재 판정에 필요한 신호로 운행 허용 범위(ODD) 이탈·복귀, 비계획 정지, 필수 센서 이상, 상태 미수신을 판정한다. 두 잡은 독립 소비자 그룹과 체크포인트를 사용한다.

### 3.3 실시간 관제

```mermaid
flowchart TD
    subgraph API["service-api · Spring Boot"]
        QUERY["차량 · 통계 조회와 경보"]
        CTRL["라이브 관제<br/>시청 세션 · WebRTC 시그널링"]
    end
    style API stroke-dasharray: 6 4
    CH["ClickHouse"] --> QUERY
    ALERT["Kafka · fleet.alerts"] --> QUERY
    QUERY -->|REST · SSE| UI["관제 화면"]
    UI <-->|시청 · 저장 요청 · SDP| CTRL
    CTRL -->|차량별 MQTT 명령| EDGE["차량"]
    EDGE <-->|SDP| CTRL
    EDGE -->|P2P| UI
    EDGE --> TURN["coturn"]
    TURN --> UI
    EDGE -->|WebRTC · WHIP| MEDIA["MediaMTX"]
    MEDIA -->|WebRTC · WHEP| UI
```

관제 화면은 API에서 최신 상태·운행 통계·클립을 조회하고 SSE로 경보를 받는다. `/api/stream`은 여러 차량을 함께 구독해도 차량별로 신호를 묶어 보낸다. 경보 시간대를 기준으로 신호 이력을 탐색하고, 보존된 영상과 점군을 Rerun으로 재생한다. 라이브 영상은 시청 요청이 있는 동안 별도 WebRTC 경로로 전달한다. [저장 구조와 조회](data-design.md#9-저장-구조와-조회)

### 3.4 Spring 서비스의 계층 구조

관제 API와 수집 서비스는 같은 패키지 규칙을 사용한다. DB에 직접 접근하는 관제 API에만 `repository`를 둔다.

| 패키지 | 역할 | 구현 예시 |
|---|---|---|
| `web`, `messaging.consumer` | HTTP 요청이나 수신 메시지를 해석해 애플리케이션 서비스를 호출한다. | [라이브 관제 API](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/web/LiveController.java) · [MQTT 배치 수신](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/messaging/consumer/TelemetryMqttConsumer.java) |
| `application` | 업무 규칙과 처리 순서를 결정한다. 수집 서비스는 Kafka가 배치의 모든 레코드 저장을 확인한 뒤에만 차량에 ACK를 보낸다. | [텔레메트리 수집](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/application/TelemetryIngestionService.java) · [클립 업로드](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/application/ClipUploadService.java) |
| `repository` | SQL 실행과 결과 매핑, 영속 엔티티 조회·저장을 담당한다. | [ClickHouse 조회](../backend/module-telemetry-query/src/main/java/io/fleetsentinel/api/telemetry/repository/TelemetryRepository.java) · [PostgreSQL 세션 저장](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/repository/LiveSessionRepository.java) |
| `messaging.producer` | Kafka 레코드와 MQTT 메시지를 구성해 발행한다. | [Kafka 레코드 발행](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/messaging/producer/TelemetryKafkaProducer.java) · [MQTT 저장 ACK](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/messaging/producer/TelemetryAckProducer.java) |
| `dto` | 요청과 응답의 필드를 Java `record`로 정의한다. | [클립 업로드 요청·응답](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/dto/ClipApi.java) · [저장 ACK](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/dto/TelemetryAck.java) |

두 실행 모듈의 `test` 작업은 같은 [ArchUnit 테스트](../backend/src/test/java/io/fleetsentinel/LayeredArchitectureTest.java)를 실행한다. HTTP 요청과 Kafka 메시지를 처리하는 메서드마다 애플리케이션 서비스를 호출하거나 메서드 참조로 전달하는지 검사한다. 컨트롤러나 메시지 소비자가 저장소에 직접 접근하거나 저장소와 프로듀서가 서비스나 컨트롤러를 참조하면 빌드가 실패한다. 시그널링처럼 여러 계층이 같은 패키지에 있는 경우에는 Spring 애너테이션으로 역할을 구분한다.

서비스는 Spring MVC에 의존하지 않는다. 예를 들어 [라이브 시그널링 서비스](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveSignalingService.java)는 협상 결과를 `CompletableFuture`로 반환하고 [컨트롤러](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/web/LiveController.java)가 HTTP 응답과 시간 제한을 관리한다.

## 4. 핵심 문제와 설계 결정

### 4.1 데이터 수집

#### 4.1.1 채널별 선택과 배치 전송

**연결 요구사항** F1 · N2

차량에서 먼저 수집 대상을 고르고 전송을 묶는다. 기본 `batch` 모드는 선택한 채널의 관측을 보고 시점까지 모아 최대 128건·64 KiB씩 보낸다. `sampled` 모드는 보고 주기나 변화량 임계치에 따라 보낼 관측을 고른다. 배치는 메시지 수를 줄이고, 채널·관측 선택은 서버가 처리할 레코드 수를 줄인다.

이상 입력은 `event` 스트림에서 우선 전송하고, 정상 상태는 `status`, 요청한 상세 관측은 `history`로 전달한다. 기본 보고 주기는 평상시 500 ms, 집중 관찰 시 100 ms이며 채널별로 조정할 수 있다. 최초 이상 탐지에 필요한 채널과 보고 주기는 평상시 정책에 포함한다.

차량 100대가 채널 하나를 `sampled` 모드에서 1초마다 한 건씩 보고하면 초당 100건이다. 평상시 95대를 10초 주기로 설정하고 집중 관찰 5대만 1초 주기로 두면 주기 보고는 평균 초당 14.5건이다.

```mermaid
---
config:
  xyChart:
    height: 290
    showDataLabel: true
---
xychart-beta
    x-axis ["100대 모두 1초", "평상시 95대 + 집중 관찰 5대"]
    y-axis "주기 보고 (건/초)" 0 --> 100
    bar [100, 14.5]
```

#### 4.1.2 사건과 요청에 따른 원본 수집

**연결 요구사항** F2 · N1 · N2

카메라·LiDAR·레이더는 채널·타임스탬프·캘리브레이션과 함께 차량의 MCAP에 기록한다. 차량에서 이상 입력을 받으면 발생 시각 10초 전부터 20초 후까지와 겹치는 파일을 보존한다. 관제 요청으로도 지정 시간대의 파일을 보존한다. 보존 기간과 용량에 따라 나머지 파일을 정리하고, 선택한 파일은 서버 저장 확인까지 보호한다. 이미 만료됐거나 기록되지 않은 구간은 요청 상태에 표시한다.

```mermaid
flowchart LR
    OLD["이전 기록"] --> PRE["사건 전 10초"] --> EVENT(["이상 감지"]) --> POST["사건 후 20초"] --> NEW["이후 기록"]
    PRE --> PIN["겹치는 MCAP 파일 보호"]
    POST --> PIN
    classDef selected fill:#dcfce7,stroke:#15803d,color:#14532d
    class PRE,EVENT,POST,PIN selected
```

`service-api`의 클립 모듈이 MQTT로 업로드 요청을 받아 작업을 만들고 파트별 사전 서명 URL을 발급한다. 차량은 이 URL로 오브젝트 스토리지에 직접 HTTPS 업로드한다. Kafka에는 위치·시간 범위·크기·체크섬을 담은 참조만 기록한다(Claim-Check).

완료 요청이 오면 API의 [전용 워커](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/application/ClipWorker.java)가 스토리지에서 완성 객체 전체를 읽어 크기와 SHA-256을 대조한다. 이때 API도 네트워크와 CPU를 쓰므로 인스턴스당 동시에 처리하는 작업을 두 건으로 제한하고, 대기 작업과 참조 발행 상태는 PostgreSQL에 둔다. 검증한 참조가 Kafka에 저장되면 차량에 완료를 알린다. [원본 참조 계약](data-design.md#53-원시-로그-참조-segmentref)

#### 4.1.3 전송 유실과 중복 처리

**연결 요구사항** N1 · N4

전송 대상은 차량 SQLite의 영속 outbox에 넣는다. `service-telemetry-ingestion`은 MQTT 배치의 모든 레코드를 Kafka에 저장한 뒤 애플리케이션 ACK를 보낸다. 차량은 배치 ID와 시퀀스 범위가 일치하는 ACK를 받으면 outbox에서 정리한다. MQTT QoS 1은 브로커 전달을 확인한다.

```mermaid
sequenceDiagram
    participant V as 차량
    participant M as EMQX
    participant B as 수집 서비스
    participant K as Kafka
    V->>V: SQLite outbox에 기록
    V->>M: 배치 전송
    M-->>V: PUBACK · outbox 보존
    M->>B: 배치 전달
    B->>K: 레코드 저장
    K-->>B: 레코드별 저장 확인
    B->>M: 전체 저장 후 애플리케이션 ACK
    M->>V: 애플리케이션 ACK
    V->>V: ACK 확인 후 정리
```

연결이 끊기거나 ACK가 유실되면 차량은 같은 배치를 다시 보낸다. Flink는 차량·기록 세대·스트림별 시퀀스 윈도우로 최근 범위의 중복을 걸러내고, ClickHouse는 안정적인 행 식별자로 재적재된 행의 중복을 조회에서 처리한다. 이 경로의 전달 보장은 at-least-once다. 개발 환경에서는 mTLS·차량별 토픽 ACL과 토픽·본문의 차량 ID 대조로 차량 신원을 확인한다. [전송 식별자와 Kafka 헤더](data-design.md#50-전송-식별자와-kafka-헤더)

#### 4.1.4 데이터 직렬화와 압축

**연결 요구사항** N2

신호와 객체는 Protobuf로 바이너리 직렬화한다. 공통 스키마로 필드와 타입을 유지하면서 텍스트 표현에 필요한 전송 바이트를 줄인다. 차량은 여러 관측을 한 MQTT 배치로 묶고, 수집 서비스는 배치를 풀어 관측별로 Kafka에 기록한다. 현재 차량 MCAP의 컨테이너 압축은 꺼져 있다. [Protobuf 스키마](../contracts/proto/ingest.proto)

### 4.2 실시간 데이터 처리

**연결 요구사항** F3 · N1 · N2 · N3

ClickHouse 적재가 밀려도 이상을 계속 판정할 수 있도록 Flink 저장 잡과 경보 잡을 분리했다. Flink SQL은 저장·실패 격리(DLQ)와 채널별 경보 경로를 정의한다. Java 커넥터는 Protobuf 해석, 값 검증·좌표 변환, 중복 처리, 차량별 상태·타이머, ClickHouse JDBC 배치 쓰기를 담당한다. 원본 상태는 JDBC에서 문자열로 바인딩해 ClickHouse의 `Enum8`에 저장한다. 타이머는 새 입력이 끊긴 상태에서도 미수신을 감지한다. [저장 SQL](../flink-pipeline/sql/jobs/storage.sql) · [경보 SQL](../flink-pipeline/sql/jobs/alerts.sql)

경보 잡은 Protobuf를 열기 전에 Kafka 헤더로 `status`·`event` 신호를 고른다. 과거에 Kafka에 기록된 `stream_id` 헤더 없는 신호도 읽을 수 있다. 오래된 이력은 저장해 조사에 쓰고, 경보는 현재 판정에 유효한 관측으로 계산한다. [시간 계약](data-design.md#6-시간-계약)

```mermaid
flowchart TD
    FIRST["첫 행 도착<br/>500 ms 타이머 시작"]
    FIRST --> COUNT["1,000행 도달"]
    FIRST --> TIMER["500 ms 경과"]
    COUNT -->|먼저 충족한 조건| WRITE["ClickHouse에 쓰기"]
    TIMER -->|먼저 충족한 조건| WRITE
    CP["체크포인트<br/>기본 10초 간격"] -->|남은 배치 쓰기| WRITE
```

Flink는 각 체크포인트에 잡 상태와 Kafka 소비 위치를 기록한다.

차량별 상태 규모가 작아 `HashMapStateBackend`로 JVM 힙에서 상태를 갱신한다. 차량당 기록 세대 1개를 가정하고, 두 잡의 4,096개 시퀀스 윈도우 5개에 각각 1 KiB, 경보 상태와 타이머에 2 KiB를 잡으면 차량 50~100대에서 약 350~700 KiB다. 이 값은 상태 예산이며, 기록 세대가 쌓일 때의 힙과 복구 시간은 운영 검증에 포함한다.

### 4.3 실시간 관제

**연결 요구사항** F2 · F4 · F5 · N2

Kafka에 경보를 기록해 API 재시작 중에도 경보 판정을 계속한다. API는 SSE로 시작·복귀를 전달하고, 별도 소비자가 경보 시작을 ClickHouse에 보관해 운행 통계와 사건 조회에 제공한다. 재전달된 경보는 동일한 이벤트 ID로 식별한다.

경보 소비자는 [구독자별 대기열](../backend/module-telemetry-query/src/main/java/io/fleetsentinel/api/telemetry/application/AlertStreamService.java)에 이벤트를 넣고, 각 구독자의 전송 작업이 브라우저에 순서대로 쓴다. 대기열이 가득 차면 해당 연결만 종료한다. 다시 연결할 때는 `Last-Event-ID`를 우선하고 헤더가 없으면 `from`을 사용한다. 해당 ID가 메모리의 보관 범위를 벗어나면 남은 경보를 처음부터 보낸다.

라이브 관제 모듈의 [LiveSessions](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveSessions.java)가 시청 세션과 카메라별 송출 권한을 관리한다. 직접 연결을 켜면 브라우저가 ICE 후보를 포함한 SDP 제안을 보내고 라이브 관제 모듈이 [OfferExchange](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/signaling/OfferExchange.java)에 등록한다. 차량은 MQTT로 전달받은 일회용 ID로 [시그널링 API](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/signaling/ExchangeController.java)에서 제안을 받아 응답한다. ICE는 직접 연결과 구성된 TURN 후보 중 연결 가능한 경로를 선택한다. 영상이 끊기면 새 PeerConnection으로 재협상한다.

차량 전체 영상 예산은 기본 6 Mbps이고 개별 송출의 목표 상한은 2 Mbps다. 같은 카메라에 시청자를 추가할 때 다른 카메라의 송출까지 합산한 예상량이 예산을 넘으면 MediaMTX로 전환한다. 전환 중에도 예산을 나누며, 최소 비트레이트를 확보할 수 없으면 새 요청을 거절한다. 기존 관제자가 WHEP 영상의 첫 프레임을 확인할 때마다 해당 개별 송출을 해제한다. 마지막 시청자가 나갈 때까지 중계 경로를 유지한다.

시청이 끝나면 송출을 정리하고, 시청 중에는 원본 업로드를 대기시켜 영상에 업링크를 우선 배정한다. 관제 화면은 표시 중인 프레임의 촬영 시각을 기준으로 가장 가까운 앞선 신호를 보여 준다. 같은 시간축으로 구간을 저장하면 차량이 선택 카메라 영상 또는 점군·신호를 포함한 분석용 MCAP을 기존 원본 경로에 보낸다.

```mermaid
flowchart LR
    S1["신호 · 12.100초"] --> MATCH["신호 · 12.200초"]
    MATCH --> FRAME(["영상 프레임 · 12.250초"])
    FRAME --> NEXT["신호 · 12.300초"]
    MATCH -. 화면에 함께 표시 .-> FRAME
    classDef selected fill:#dcfce7,stroke:#15803d,color:#14532d
    class MATCH selected
```

프레임 촬영 시각이 12.250초인 경우 12.200초에 기록된 신호를 함께 표시한다.

관제 명령은 요청과 차량의 처리 결과를 기록한다. 동일 명령 ID의 재시도에는 기존 결과를 반환하고, 명령 버전과 만료 시각을 확인해 과거 요청이 최신 정책이나 송출 상태를 덮는 일을 막는다.

## 5. 검증 범위

| 범위 | 로컬 검증 |
|---|---|
| 입력과 수집 | nuScenes·Webots 입력을 Kafka·ClickHouse·원격 원본과 대조하고, 채널 정책과 차량 명령 반영을 확인한다. |
| 장애와 복구 | ACK 유실과 재전송, 브로커 재시작, 원본 업로드 재개, 저장 검증 실패, Flink 중복 처리와 실패 격리를 확인한다. |
| 관제와 재생 | 경보 시작·복귀, 라이브 시청, 영상 시간에 맞춘 구간 저장, MCAP 독립 재생을 확인한다. |

운영 전에는 실제 차량과 이동통신망에서 동시 접속·재접속, 조회와 경보 지연, 차량 디스크·전력 사용량을 측정한다. 서버는 Kafka·Flink의 지연과 복구, PostgreSQL·오브젝트 스토리지의 고가용성, 원격 WebRTC 연결과 운영자 인증을 검증한다. [로컬 검증 명령](../Makefile) · [데이터 검증](data-design.md#10-검증)
