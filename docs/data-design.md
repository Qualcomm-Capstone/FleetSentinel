# FleetSentinel 데이터 설계

차량 신호와 객체 메타데이터는 Protobuf로 전송하고 ClickHouse에서 조회한다.
카메라·LiDAR·레이더는 차량에서 MCAP에 기록하고, 선택한 구간의 파일과 참조를 각각
오브젝트 스토리지와 Kafka에 보낸다. 실제 관측과 시뮬레이션의 차이는 시간과 좌표, 신호 단위를 함께 확인해야 한다.

- [원천 구조](#2-nuscenes-구조) · [데이터셋과 시뮬레이션](#3-원천-데이터) · [채널별 발생량](#4-채널별-발생량)
- [필드 계약](#5-필드-계약) · [시간 계약](#6-시간-계약) · [좌표 계약](#7-좌표-계약)
- [검증 규칙](#8-데이터-검증과-원천-해석) · [저장과 조회](#9-저장-구조와-조회) · [기존 검증 결과](#10-검증)

---

## 1. 재생 화면으로 보는 세 가지 데이터

### 1.1 카메라·점군·차량 신호 재생

**Rerun**으로 약 20초 길이의 `scene-0061`을 재생한 화면이다.

![scene-0061의 Rerun 재생: 전방 카메라, LiDAR와 객체 주석, 속도와 조향 그래프](../simulation/assets/data-rerun-scene-0061.png)

*scene-0061 재생 화면. 위쪽은 전방 카메라와 3D 공간, 아래쪽은 속도·조향 그래프다.
원천: nuScenes / Motional.*

- **카메라:** `CAM_FRONT`의 JPEG 이미지로 도로 상황을 확인한다.
- **점군:** LiDAR가 측정한 반사 위치를 3D 점으로 표시한다.
- **객체 박스:** nuScenes의 3D 객체 주석으로 위치·크기·방향을 표시한다.
- **신호 그래프:** ego_pose 시각에 가장 가까운 CAN 값을 연결해 속도·조향 변화를 표시한다.

타임라인을 이동하며 같은 구간의 영상·점군·신호를 확인한다.
재생본 생성과 실행은 [시뮬레이션 실행 안내](../simulation/README.md#실행)를 따른다.

### 1.2 데이터 분류와 레코드 단위

```mermaid
flowchart TD
    D["한 주행 장면"] --> S["① 차량 신호"]
    D --> A["② 객체 메타데이터"]
    D --> R["③ 원시 센서"]
    S --> S1["한 채널의 한 관측 = 1건<br/>조향각·IMU·ego_pose<br/>1,307.7 레코드/s"]
    A --> A1["한 시점의 객체 박스 = 1건<br/>위치·크기·방향·분류<br/>94.3 객체/s"]
    R --> R1["사진 또는 점군 파일 = 1건<br/>카메라·LiDAR·레이더<br/>158.8 파일/s · 25.89 MiB/s"]
```

그림의 수치는 mini 10장면에서 얻은 원천 발생량이다. 클라우드 전송량은 채널 선택, 보고 간격,
사건 구간에 따라 달라진다. [전송 정책과 아키텍처](sdd.md)

---

## 2. nuScenes 구조

### 2.1 데이터베이스 스키마

nuScenes는 JSON 테이블의 `token`으로 행을 식별하고, `*_token`으로 다른 테이블을 참조한다.
구조를 **주행·센서 데이터**와 **객체 주석**으로 나누어 표시했다.
각 상자에는 조회에 필요한 주요 필드를 적었다.

#### 주행 구간과 센서 파일

```mermaid
erDiagram
    log ||--o{ scene : log_token
    scene ||--|{ sample : scene_token
    sample ||--|{ sample_data : sample_token
    ego_pose ||--o{ sample_data : ego_pose_token
    calibrated_sensor ||--o{ sample_data : calibrated_sensor_token
    sensor ||--o{ calibrated_sensor : sensor_token

    log {
        string token PK
        string vehicle
        string date_captured
        string location
    }
    scene {
        string token PK
        string log_token FK
        string name
        int nbr_samples
        string first_sample_token FK
        string last_sample_token FK
    }
    sample {
        string token PK
        string scene_token FK
        int64 timestamp
        string prev FK
        string next FK
    }
    sample_data {
        string token PK
        string sample_token FK
        string ego_pose_token FK
        string calibrated_sensor_token FK
        string filename
        int64 timestamp
        boolean is_key_frame
        string prev FK
        string next FK
    }
    ego_pose {
        string token PK
        int64 timestamp
        float_array translation
        float_array rotation
    }
    calibrated_sensor {
        string token PK
        string sensor_token FK
        float_array translation
        float_array rotation
        matrix camera_intrinsic
    }
    sensor {
        string token PK
        string channel
        string modality
    }
```

`scene`은 약 20초 주행 구간, `sample`은 약 0.5초 간격의 키프레임이다.
각 `sample_data`에는 센서 파일 경로와 관측 시각, 해당 시점의 차량 자세·캘리브레이션 참조가 들어 있다.

#### 키프레임의 객체 주석

```mermaid
erDiagram
    sample ||--o{ sample_annotation : sample_token
    instance ||--|{ sample_annotation : instance_token
    category ||--o{ instance : category_token
    visibility ||--o{ sample_annotation : visibility_token
    sample_annotation }o--o{ attribute : attribute_tokens

    sample {
        string token PK
        int64 timestamp
    }
    sample_annotation {
        string token PK
        string sample_token FK
        string instance_token FK
        string visibility_token FK
        string_array attribute_tokens FK
        float_array translation
        float_array size
        float_array rotation
        int num_lidar_pts
        int num_radar_pts
    }
    instance {
        string token PK
        string category_token FK
        string first_annotation_token FK
        string last_annotation_token FK
    }
    category {
        string token PK
        string name
    }
    visibility {
        string token PK
        string level
    }
    attribute {
        string token PK
        string name
    }
```

객체 주석은 `sample`에 연결된다. 같은 키프레임의 센서 파일과 객체 박스를 함께 조회할 수 있다.
`instance`는 한 장면 안에서 같은 객체의 주석을 연결하고, `category`는 차량·보행자 등의 분류를 나타낸다.
위의 FK 표시는 JSON 테이블 간 참조 관계다.

<details>
<summary>nuScenes 공식 전체 스키마</summary>

![nuScenes 공식 데이터베이스 전체 스키마](https://www.nuscenes.org/public/images/nuscenes-schema.svg)

출처: [nuScenes 공식 스키마 정의](https://github.com/nutonomy/nuscenes-devkit/blob/master/docs/schema_nuscenes.md).

</details>

#### 키프레임과 스윕

센서는 키프레임 사이에도 관측을 계속한다. 이 중간 관측을 **스윕(sweep)**이라고 부른다.
아래 그림은 관측 순서를 단순화한 것이다.

```mermaid
flowchart LR
    K0["키프레임 센서 데이터<br/>is_key_frame = true"] --> W1["sweep"]
    W1 --> W2["sweep"]
    W2 --> K1["다음 키프레임 센서 데이터<br/>is_key_frame = true"]
    S0["sample A + 객체 주석"] -.-> K0
    S1["sample B + 객체 주석"] -.-> K1
```

센서별 `sample_data.prev/next` 체인을 순회하면 키프레임과 스윕을 모두 읽을 수 있다.
비키프레임의 `sample_token`은 시간상 가장 가까운 **다음 sample**을 참조한다.
[공식 sample_data 규칙](https://github.com/nutonomy/nuscenes-devkit/blob/master/docs/schema_nuscenes.md#sample_data)

mini 센서 파일의 **84.5%가 스윕**이다. 원본 보존 시 전체 체인을 순회하고 파일 수를 대조한다(§10.2).

### 2.2 원천과 프로젝트 레코드의 대응

```mermaid
flowchart LR
    CAN["CAN bus 확장 + ego_pose"] --> S["① 신호<br/>차량 상태·운동"]
    ANN["sample_annotation"] --> A["② 객체 메타데이터<br/>주변 객체 재생"]
    FILE["samples/ + sweeps/"] --> R["③ 원시 센서<br/>사진·점군 원본"]
```

CAN bus 확장은 별도로 내려받는다. 객체 메타데이터에는 사람이 작성한 3D 주석을 사용한다.

### 2.3 회전과 위치 표현

**쿼터니언(quaternion)**은 물체의 방향과 회전을 표현하는 데 사용한다.
3차원 회전은 **어떤 축을 중심으로 얼마나 돌리는가**로 설명할 수 있다.
단위 쿼터니언은 이 회전축과 회전각을 네 값 `(w, x, y, z)`에 담는다.
회전각이 θ일 때 `w = cos(θ/2)`, `(x, y, z) = 단위 회전축 × sin(θ/2)`로 표현한다.
z축을 중심으로 90° 회전한 예는 약 `(0.7071, 0, 0, 0.7071)`이다.
[회전축·각도와 쿼터니언의 관계 — SciPy 공식 문서](https://docs.scipy.org/doc/scipy/reference/generated/scipy.spatial.transform.Rotation.from_quat.html)

이 프로젝트에서는 다음 세 곳에 사용한다.

- **차량 자세:** `ego_pose.rotation`으로 지도 좌표계에서 차량이 향하는 방향과 기울기를 나타낸다.
- **센서 장착 방향:** `calibrated_sensor.rotation`으로 센서 좌표를 차량 좌표로 회전시킨다. 장착 위치의 평행이동을 함께 적용해 점군을 정렬한다(§7.2).
- **객체 박스 방향:** `sample_annotation.rotation`으로 주변 차량·보행자의 3D 박스를 해당 방향으로 배치한다.

Flink는 신호와 객체 박스의 회전 쿼터니언 중 검사 대상의 크기가 1에 가까운지 확인한다(§8.3).
nuScenes의 성분 순서는 `(w, x, y, z)`이며, 재생기는 Rerun에 전달할 때 `(x, y, z, w)`로 순서를 바꾼다.
회전의 합성·역변환과 정규화 예시는 [ROS 2의 쿼터니언 기초 설명](https://github.com/ros2/ros2_documentation/blob/rolling/source/ROS-Framework/interfaces/Working-with-interfaces/Quaternion-Fundamentals.rst)에서 확인할 수 있다.

**ENU(East-North-Up)**는 지도 원점을 기준으로 동쪽·북쪽·위쪽 거리를 미터로 표현하는 좌표계다.
`ego_pose.translation`에 이 좌표를 사용하며, 지도 표시용 위경도 변환은 §7에서 설명한다.

---

## 3. 원천 데이터

### 3.1 데이터셋 규모와 센서 구성

[nuScenes](https://www.nuscenes.org/)는 보스턴·싱가포르의 실도로에서 수집한 자율주행 데이터셋이다.
전체 공개본은 약 20초 길이의 1,000장면으로 구성된다. 아래 발생량과 검증 기록은 **v1.0-mini 10장면** 기준이며, 현재 재생 스크립트는 trainval 장면도 읽는다.

```mermaid
flowchart TD
    MINI["v1.0-mini<br/>10장면 · 총 196.5초"]
    MINI --> FRAME["키프레임<br/>404개"]
    MINI --> FILE["센서 파일<br/>31,206개 · 4.97 GiB"]
    MINI --> OBJ["객체 주석<br/>18,538개 · 18종"]
    FRAME --> TIME["장면당 19.1~20.0초<br/>평균 19.7초"]
    FILE --> CAM["카메라 6대<br/>전방·후방·좌우"]
    FILE --> LIDAR["LiDAR 1대<br/>HDL32E · 32빔"]
    FILE --> RADAR["레이더 5대<br/>전방·좌우 전후방"]
```

원천 수집 차량은 두 대이며, 수집 지역은 보스턴과 싱가포르다.
**CAN bus 확장은 별도로 내려받아야 한다.** 데이터는 [nuScenes 이용 약관](https://www.nuscenes.org/terms-of-use)에 따라 로컬에서 관리한다.

### 3.2 장면 길이와 시간 간격

각 장면은 긴 주행에서 선택한 약 20초 구간이다. 장면 전환 시 위치와 시각이 바뀌므로,
지오펜스 체류 시간 같은 연속 분석은 장면별로 나누어 처리한다.
장시간 운행 분석에는 연속 로그나 별도 시뮬레이션이 필요하다.

### 3.3 동시 재생 스트림

다중 차량 재생은 nuScenes 장면에 가상 `vehicle_id`를 부여한다. N은 두 원천 차량의 기록을
재사용해 만든 **동시 재생 스트림 수**다. [다중 차량 재생 코드](../simulation/fleet_replay.py)

### 3.4 Webots 시뮬레이션

Webots 데모는 카메라 6대(각 12 Hz), 32채널 LiDAR 1대(20 Hz), 레이더 5대(각 13 Hz)를
시뮬레이션 시각으로 기록한다. 카메라 기본 인코딩은 프레임별 BGRA/LZ4다. LiDAR는
`x/y/z`와 레이어, 점별 시각을 저장하고 레이더는 거리·방위각·방사 속도·수신 전력을 보존한다.
센서가 제공하지 않는 LiDAR 반사 강도나 레이더의 3차원 속도 성분은 생성하지 않는다.
[Webots 센서 구성](../simulation/README.md#webots-nuscenes-기준-센서-구성) · [센서 인코딩](../simulation/webots/webots_source.py)

---

## 4. 채널별 발생량

기존 v1.0-mini 10장면의 관측 수와 원시 센서 파일 크기를 기록했다.
재현에는 v1.0-mini 메타데이터와 해당 센서 파일, CAN bus 확장이 필요하다.
원시 센서·객체는 장면 스팬 합 **196.5초**, 신호는 **199.5초**를 기준으로 계산했다.
KiB = 1,024 B, MiB = 1,024 KiB다.

### 4.1 원시 센서: 12채널, 25.89 MiB/s

```mermaid
pie showData
    title 원시 센서의 초당 데이터 크기 (MiB/s)
    "LiDAR 1채널" : 13.26
    "카메라 6채널" : 12.14
    "레이더 5채널" : 0.49
```

LiDAR 한 채널이 원시 데이터 크기의 약 절반을 차지한다.
프레임당 약 3.5만 포인트를 float32 5개(x, y, z, intensity, ring)로 저장한다.
카메라는 1600×900 JPEG, 레이더는 텍스트 헤더와 바이너리를 갖는 PCD 형식이다.
전체 발생량을 10진 단위로 환산하면 **27.15 MB/s**다.

<details>
<summary>센서 종류별 형식·주기·파일 크기</summary>

- **LiDAR 1채널:** 20.0 Hz, 평균 678.1 KiB/파일. `LIDAR_TOP`.
- **카메라 6채널:** 11.8~11.9 Hz, 평균 157.8~183.2 KiB/파일. 전방·후방과 각각의 좌우 채널.
- **레이더 5채널:** 13.4~13.7 Hz, 평균 5.4~9.1 KiB/파일. 전방·좌우 전후방 채널.

전체 발생량은 **158.8 파일/s**다.

</details>

### 4.2 차량 신호: 7채널, 1,307.7 레코드/s

레코드 하나는 한 채널의 한 샘플이다. mini 전체 신호는 **260,890건**이다.

```mermaid
pie showData
    title 차량 신호 260,890건의 채널 분포
    "zoesensors" : 188287
    "ms_imu" : 19608
    "zoe_veh_info" : 19583
    "steeranglefeedback" : 19298
    "pose" : 9780
    "ego_pose" : 3935
    "vehicle_monitor" : 399
```

페달·조향 센서인 `zoesensors`가 **943.8 Hz**로 신호 건수의 **72.2%**를 차지한다.
`ego_pose`는 `LIDAR_TOP` 체인에서 읽어 19.7 Hz로 구성한다.

<details>
<summary>채널별 주기와 주요 필드</summary>

- **`zoesensors` — 943.8 Hz, 188,287건:** `brake_sensor`, `steering_sensor`, `throttle_sensor`.
- **`ms_imu` — 98.3 Hz, 19,608건:** `linear_accel[3]`, `q[4]`, `rotation_rate[3]`.
- **`zoe_veh_info` — 98.2 Hz, 19,583건:** 바퀴별 속도 4종, `odom`, `steer_raw`, `meanEffTorque`, `regen` 등 17필드.
- **`steeranglefeedback` — 96.7 Hz, 19,298건:** 조향 휠 회전각 `value`(rad).
- **`pose` — 49.0 Hz, 9,780건:** `pos`, `vel`, `accel`, `orientation`, `rotation_rate`.
- **`ego_pose` — 19.7 Hz, 3,935건:** `translation[3]`, `rotation[4]`, 파생 `lat`/`lon`, `location`.
- **`vehicle_monitor` — 2.0 Hz, 399건:** `vehicle_speed`, `yaw_rate`, `steering`, `brake`, `throttle`, `gear_position`, 바퀴 rpm 2종, `battery_level`, 방향지시등 등 14필드.

측정 스크립트의 신호 바이트 수는 값 맵을 JSON으로 직렬화한 크기다.
현재 전송량은 실제 선택된 Protobuf 배치와 헤더를 기준으로 계산한다.

</details>

재생용 `SignalRecord`는 ego_pose 시각에 CAN 값을 최근접 결합해 만든다.
결과는 **19.7 Hz, 3,935건**이며, 각 채널의 원천 샘플은 채널별 레코드로 관리한다.
클라우드로 보낼 레코드는 수집 정책에 따라 선택하고 영속 outbox에 기록한다.

### 4.3 객체 메타데이터: 18,538개 박스

키프레임은 약 **2 Hz**, 프레임당 객체는 평균 **45.9개**, 최대 **156개**다.
원천 객체는 초당 약 **94.3개**다. MQTT는 객체를 레코드별로 담고
키프레임 경계와 독립적으로 배치의 건수·바이트 제한에 맞춰 나눈다.

### 4.4 동시 스트림 수에 따른 발생량

원천 전량을 재생할 때의 예상 발생량은 동시 스트림 수 N에 비례한다.

```text
신호 레코드/초 = 1,307.7 × N
객체 레코드/초 = 94.3 × N
원시 데이터/초 = 25.89 MiB × N
```

차량당 스트림 1개를 가정하면 동시 접속 설계 기준인 차량 50~100대에 `N = 50~100`을
대입할 수 있다. 클라우드 전송량은 보고 간격·선택 채널·집중 관찰 비율·이력 요청량에 따라
따로 산정한다. [채널별 선택과 배치 전송](sdd.md#411-채널별-선택과-배치-전송)

---

## 5. 필드 계약

차량은 신호와 객체를 Protobuf 메시지로 만들어 MQTT 배치에 담는다.
`service-telemetry-ingestion`은 배치를 풀어 각 메시지를 Kafka 레코드로 발행한다.
`service-api`의 클립 모듈은 검증을 마친 원본 파일의 참조를 같은 토픽에 발행한다.
[Protobuf 정의](../contracts/proto/ingest.proto)

### 5.0 전송 식별자와 Kafka 헤더

Kafka의 기본 텔레메트리 토픽은 `telemetry.records`, 파티션 키는 `vehicle_id`다.
재시도에서도 **`(vehicle_id, boot_id, seq)`**를 유지한다. 헤더는 본문과 분리해 UTF-8로 저장한다.

| 헤더 | 값과 의미 |
|---|---|
| `vehicle_id` | 인증 경로로 식별한 차량 |
| `boot_id` | 수집 서비스가 차량·원천 boot·stream으로 만든 UUIDv5. 클립 참조에는 `clip-<작업 ULID>` 사용 |
| `seq` | 영속 수용 시 발급한 순번. MQTT는 stream별로 할당하며 서버 클립 참조는 `0` |
| `kind` | `RECORD_KIND_SIGNAL`, `RECORD_KIND_PERCEPTION`, `RECORD_KIND_SEGMENT_REF` |
| `payload_format` | `protobuf-v1`. Kafka value는 `kind`에 대응하는 단일 메시지의 직렬화 바이트 |
| `source_boot_id` | MQTT 차량 outbox의 원래 세션 ID |
| `stream_id` | MQTT 전달 목적. `status`, `event`, `history` |
| `report_interval_ms` | MQTT 보고 간격. 최신성·미수신 기준 계산에 사용 |
| `producer_origin` | 서버가 발행한 클립 참조에 `clip-upload` 표시 |

차량 인증서의 CN은 `vehicle-` 접두사를 포함해 최대 64자다. 수집·라이브·클립 모듈은
[공통 구독 처리](../backend/common/src/main/java/io/fleetsentinel/mqtt/MqttSubscription.java)에서
브로커가 모든 토픽에 QoS 1을 승인했는지 확인한다. 연결이 유지돼도 구독이 거절되거나 QoS가 낮아지면 재시도한다.

플랫폼은 MQTT QoS 1에서 브로커의 PUBACK과 수집 서비스의 application ACK를 구분한다.
차량은 `fleet/v1/{vehicle_id}/up/{stream}`에 영속 outbox의 배치를 발행하고,
`fleet/v1/{vehicle_id}/ack/{stream}`에서 application ACK를 받는다. 배치는 `FSMQ\x03` 접두사,
32바이트 SHA-256 배치 ID, `MqttTelemetryBatch` 본문으로 구성한다. 배치 ID는 접두사와 본문의
연결 바이트에 대해 계산한다. 배치에는 한 stream의 연속 시퀀스가 최대 128건, 프레임 전체는
최대 64 KiB 들어간다. 재전송에는 SQLite에 저장한 동일 배치 바이트를 사용한다.

수집 서비스는 배치 전체의 Kafka 쓰기가 성공하면 차량·원천 boot·stream·배치 ID·첫 순번·마지막 순번을
JSON으로 돌려준다. 차량은 보관한 배치와 결과가 일치할 때 해당 outbox 범위만 삭제한다.
이 확인의 범위는 Kafka까지다. Flink의 ClickHouse 적재는 비동기로 진행된다.
[MQTT 배치 정의](../edge/fleetsentinel_ingest/mqtt_contract.py) ·
[배치 전송과 저장 ACK](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/application/TelemetryIngestionService.java) · [차량 SQLite](../edge/fleetsentinel_ingest/telemetry_store.py)

서버가 발행하는 클립의 본문과 헤더는 PostgreSQL outbox에 함께 저장한다. 참조가 재발행되면
Flink는 인증된 발행 경로가 표시한 `producer_origin`·종류·boot·순번 조합을 확인한 뒤 센서
시퀀스 창을 거치지 않고 저장 경로로 보낸다. 파일마다 새 boot가 생겨도 센서 상태가 유지되고,
클립 참조의 중복은 ClickHouse 조회 뷰에서 처리된다. [클립 발행](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/messaging/producer/ClipReferenceProducer.java) ·
[Flink 중복 제거](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/dedup/DedupFunction.java)

### 5.1 신호 `VehicleSignal`

레코드 하나는 한 채널의 한 관측이다. 값은 타입별 맵에 담고 결측값은 키를 생략해 표현한다.

| 필드 | Protobuf 타입 | 의미 |
|---|---|---|
| `scene_id`, `channel` | `string` | 장면과 신호 채널. Flink는 두 값이 비어 있으면 거절 |
| `sensor_time`, `log_time` | `int64` | 발생·기록 시각. Epoch 마이크로초 |
| `values_num` | `map<string, double>` | 속도·조향·제동과 같은 스칼라 |
| `values_vec` | `map<string, DoubleVector>` | 위치·가속도·쿼터니언 등. 각 값은 `repeated double`을 감싸는 메시지 |
| `values_str` | `map<string, string>` | 지역, 데이터 원천, 좌표계, 단위 등 채널별 메타데이터 |

`ego_pose`의 좌표는 원천에 따라 달라진다. nuScenes는 `translation`과 `rotation` 벡터 및
`location`을, Webots는 `lat`·`lon`·`altitude_m`, `webots_position`과 원천·좌표계 표시를
제공한다. 각 원천의 지도 좌표 변환은 §7을 따른다.

nuScenes의 `vehicle_monitor.vehicle_speed`는 km/h, `brake`는 bar, `steering`은 도 단위다.
`steeranglefeedback.value`는 rad, `ms_imu.rotation_rate`는 rad/s다. mini 측정에서
`steeranglefeedback.value`는 −5.13~5.48 rad, `vehicle_speed`는 0~53.8 km/h였다.
[nuScenes CAN bus 필드 정의](https://github.com/nutonomy/nuscenes-devkit/blob/master/python-sdk/nuscenes/can_bus/README.md#can-bus-messages)

운행 판단은 `fleet_status`의 `speed_mps`, `mission_active`, `planned_stop`,
`sensor_healthy`를 사용한다. Webots는 시나리오 상태에서 이 값을 만들고 조향·제동 지령을
함께 남긴다. nuScenes CAN의 `vehicle_monitor`는 원천의 계측 신호이며 임무·센서 건전성 값은
합성하지 않는다. [Webots 신호 생성](../simulation/webots/webots_source.py) ·
[운행 경보 판정](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/alert/VehicleMonitorFunction.java)

### 5.2 객체 메타데이터 `PerceptionObject`

레코드 하나는 키프레임에서 주석으로 표시한 3D 박스 하나다.
`track_id`는 같은 nuScenes 장면 안에서만 연결에 사용한다.

| 필드 | Protobuf 타입 | 의미 |
|---|---|---|
| `scene_id`, `sample_id`, `track_id`, `category` | `string` | 장면·키프레임·객체·분류. Flink는 빈 값을 거절 |
| `sensor_time` | `int64` | 키프레임 시각. Epoch 마이크로초 |
| `attribute` | `optional string` | `vehicle.moving` 등 속성. nuScenes에서 여러 속성이 있으면 첫 항목을 저장 |
| `center_x/y/z` | `double` | 박스 중심. 지역 지도의 global 프레임, m |
| `size_w/l/h` | `double` | 폭·길이·높이 순, 각 값이 양수 |
| `rot_w/x/y/z` | `double` | 박스 자세의 단위 쿼터니언 |
| `visibility` | `string` | 가시 비율 구간. `v0-40`, `v40-60`, `v60-80`, `v80-100` |
| `num_lidar_pts`, `num_radar_pts` | `int32` | 원천 주석에 기록된 박스 내부 점 수. 0도 정상 관측 |

박스에는 지도 지역 식별자가 없다. 현재 Flink는 박스의 로컬 중심을 그대로 적재하며
ClickHouse 객체 행의 `lat`·`lon`은 NULL로 남긴다.
[nuScenes 주석 변환](../simulation/nuscenes/nuscenes_player.py) ·
[Flink 디코더](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/transform/DecodeFunction.java)

### 5.3 원시 로그 참조 `SegmentRef`

파일은 오브젝트 스토리지에 두고 ClickHouse 클립 카탈로그에서 차량과 시간으로 조회한다.
차량은 MQTT의 `fleet/v1/{vehicle_id}/clip/request`로 작업을 요청하고
`fleet/v1/{vehicle_id}/clip/response`로 파트별 서명 URL을 받는다.
차량에서 S3 호환 스토리지로 파일을 직접 전송할 때는 HTTPS 멀티파트 업로드를 사용한다.

| 필드 | Protobuf 타입 | 의미 |
|---|---|---|
| `segment_id`, `scene_id` | `string`, `optional string` | 클립 식별자와 장면. 클립 모듈은 작업 ULID를 식별자로 사용 |
| `blob_uri` | `string` | 원본 파일의 객체 저장 위치 |
| `t_start`, `t_end` | `int64` | 센서 발생 시각 기준의 구간. Epoch 마이크로초 |
| `sensor_channels` | `repeated string` | MCAP에 담긴 채널 목록 |
| `size_bytes`, `sample_count` | `int64`, `int32` | 파일 바이트 수와 MCAP 메시지 수 |
| `checksum` | `string` | SHA-256을 16진수 64자로 표현 |
| `state`, `drop_reason` | `State`, `optional string` | 카탈로그의 `UPLOADED` 또는 `DROPPED` 상태와 사유. 클립 모듈은 검증한 파일에 대해 `UPLOADED` 참조를 발행 |
| `calibration` | `map<string, string>` | 채널별 캘리브레이션을 JSON 문자열로 저장 |

| 식별자 | 범위와 역할 |
|---|---|
| 라이브 구간 저장 `request_id` | `raw_export_request`의 `command_id`로 사용. 상태 조회와 재시도는 같은 `request_id`를 참조하며 각 명령은 별도 ID를 가짐 |
| 파일 보존 명령 `command_id` | `clip_request`의 멱등 키. 후속 `clip_status.request_id`로 전달 |
| 파일 ID | 차량 spool manifest의 영속 키. 업로드 `create.request_id`에 사용 |
| 서버 작업 `id`와 참조 `segment_id` | 서버가 같은 차량·파일 요청에 같은 작업 ULID를 반환 |
| `upload_id` | 현재 multipart 세대. 같은 작업 아래 갱신 가능 |
| `correlation_id` | 개별 MQTT 요청·응답 연결 |

`create`의 `t_start_us`·`t_end_us`는 참조의 `t_start`·`t_end`가 되고,
`sha256`은 `checksum`이 된다. `scene_id`, `sensor_channels`, `size_bytes`, `sample_count`,
`calibration`은 동명 필드로 전달한다. `part_size_bytes`는 업로드의 분할 크기이며 기본값은 16 MiB다.
서버는 `0 < t_start ≤ t_end`와 UTC 2300-01-01 이전의 종료 시각을 검사한다.
[업로드 요청 검증](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/dto/ClipApi.java) ·
[참조 인코더](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/messaging/producer/ClipReferenceEncoder.java)

클립 작업과 outbox는 라이브 세션·명령과 같은 [PostgreSQL 연결 풀](../backend/service-api/src/main/java/io/fleetsentinel/api/config/PostgresConfiguration.java)을 사용한다.
클립 업로드 모듈과 라이브 관제 모듈이 각각 마이그레이션 SQL을 제공하고, `service-api`는 Flyway로 두 모듈의 SQL을 버전 순서대로 PostgreSQL에 적용한다.
검증 워커는 완성 객체 전체를 읽어 크기와 SHA-256을 확인한 뒤 참조를 PostgreSQL에 저장한다.
인스턴스마다 두 워커가 DB에서 작업을 가져온다. 워커가 중단되면 임대 기간이 지난 뒤 다른 워커가 작업을 이어받는다.
재시도 간격은 연속 실패 횟수에 따라 2초부터 최대 300초까지 두 배씩 늘어난다. 작업이 성공하면 횟수를 초기화한다.
[V3 마이그레이션](../backend/module-clip-upload/src/main/resources/db/migration/V3__clip_retry_count.sql)은 진행 중인 작업의 기존 선점 횟수를 0으로 바꾸고 임대와 예약 시각은 유지한다.
참조의 Kafka ACK까지 DB에 기록하면 작업 상태를 `COMPLETED`로 바꾸며, 차량은 이 receipt를
SQLite에 저장한 뒤 파일의 pin을 해제한다. `part_urls`는 현재 `upload_id`를 반환한다.
오래된 세대의 `complete`가 409로 돌아오면 차량은 새 세대를 조회하고 ETag를 비운 뒤 파트를 다시 전송한다.
[클립 JPA 설정](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/config/ClipConfiguration.java) ·
[서버 작업과 outbox](../backend/module-clip-upload/src/main/resources/db/migration/V1__clip_upload_jobs.sql) ·
[차량 업로드 상태](../edge/fleetsentinel_ingest/clips/upload_store.py)

요청 시간 범위는 `[start_us, end_us)`다. 요청 여러 건이 한 파일을 공유할 수 있고,
한 요청이 여러 회전 파일에 걸칠 수 있다. 조회 결과의 `coverage`는 요청 시각 범위와 확보 파일
범위의 교집합을 합친 값이다. 센서별 프레임 연속성을 판단하려면 `missing`, 채널 목록,
채널별 실제 메시지 수를 함께 확인한다. [파일 선택과 보존](../edge/fleetsentinel_ingest/clips/store.py)

### 5.4 실패 격리 `DlqEnvelope`

Flink 저장 잡은 Kafka 헤더와 형식을 검증한 뒤 `kind`에 맞춰 Protobuf를 읽는다. 격리 토픽의 기본값은 `telemetry.dlq`다. Kafka 값이
유효한 메시지 바이트가 아니면 `PARSE_FAILURE`, 형식 헤더·종류·필수 식별자가 유효하지 않으면
`SCHEMA_VALIDATION_FAILURE`, 값 검사가 실패하면 `BUSINESS_RULE_FAILURE`로 분류한다.
`producer_origin` 또는 `payload_format`이 중복되거나 값이 null이면 원본 헤더를 보존한 채 격리한다.
이 기록은 차량의 중복 제거 상태에 영향을 주지 않는다.
`DlqEnvelope`의 `format_version`은 3이며 Kafka 헤더의 `payload_format`은 `protobuf-v1`이다.
처리 단계·시각·오류를 원본 바이트, Kafka 토픽·파티션·오프셋·키, 순서를 보존한 헤더와 함께 기록한다.

스키마에는 `SINK_WRITE_FAILURE`도 정의되어 있다. 현재 ClickHouse 배치 쓰기에서 오류가
발생하면 저장 잡이 실패하고 체크포인트에서 복구한다. 서버의 클립 무결성 오류는 업로드 작업 상태에서 확인한다. [DLQ 직렬화](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/DlqSerializationSchema.java) ·
[ClickHouse 쓰기](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/sink/ClickHouseSink.java)

---

## 6. 시간 계약

### 6.1 발생·기록·적재 시각

| 필드 | 기준 | 용도 |
|---|---|---|
| `sensor_time` | 관측의 발생 시각. 재생은 관측 간 상대 시차를 유지하며 실행 시간축에 매핑 가능 | 조회 범위, 날짜 파티션, 최신 위치, 경보와 집계 |
| `log_time` | 온보드 기록 시각을 담는 필드. 현재 nuScenes 실시간 재생은 처리 시각, Webots는 시뮬레이션 관측 시각을 기록 | 원천의 시계 계약에 따른 기록 지연 해석 |
| `ingest_time` | 서버 적재 시 부여하는 ClickHouse 버전 시각 | 중복 행에서 최신 삽입 버전 선택 |

텔레메트리의 시간 단위는 epoch µs, ClickHouse 컬럼은 `DateTime64(6, 'UTC')`다.
MCAP 메시지의 시각은 ns 단위이므로 원본 기록기는 관측 시각을 1,000배 해 기록한다.
nuScenes의 차량 신호와 물리 파일은 관측별 시각을 유지하고 객체에는 키프레임 시각을 적용한다.
별도 시계를 비교해 지연을 계산하려면 차량과 서버의 동기화 및 각 필드가 담는 시계 종류를 확인한다.
[nuScenes 재생 시간축](../simulation/nuscenes/nuscenes_runtime.py) ·
[MCAP 기록기](../edge/fleetsentinel_ingest/clips/recorder.py)

### 6.2 지연 이력과 현재 상태

업로드 대상으로 수용한 이력은 발생 시각으로 조회한다. MQTT `history_request`의 상세 이력 선택은
SQLite의 수신 시각을 기준으로 하고 원본 클립 구간과 MCAP 분석 파일의 선택은 발생 시각을 쓴다.
최신 차량 위치는 유효 좌표를 포함한 `ego_pose`의 발생 시각으로 선택한다.

Flink는 `history`를 실시간 경보에서 제외한다. MQTT 차량 상태의 유효 시간은 보고 간격의 세 배와
`MONITOR_STALE_MS` 중 큰 값이다. 발생 후 이 시간이 지난 신호는 복구 경보를 만들 수 없다.
미수신 타이머는 마지막 유효 신호를 받은 시각부터 같은 시간만큼 기다린다.
ODD 위치에는 별도의 위치 유효 시간(기본 5초)과 보고 간격의 세 배 중 큰 값을 적용한다.
두 탐지기 모두 이전 관측보다 늦게 발생한 신호만 반영하고, 서버보다 5초 넘게 앞선 MQTT 관측은 제외한다.
Webots 데모는 실행 시작 시각에 시뮬레이션 경과 시간을 더해 관측 시각을 만든다.
획득 벽시계 시각은 라이브의 전송 지연 계산에 별도로 쓸 수 있다.
[Flink 실시간 필터](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/model/Decoded.java) ·
[최신 위치 조회](../backend/module-telemetry-query/src/main/java/io/fleetsentinel/api/telemetry/repository/TelemetrySql.java) ·
[Webots 기록 시간축](../simulation/webots/webots_runtime.py)

---

## 7. 좌표 계약

### 7.1 지도 표시 좌표

nuScenes의 `ego_pose.translation`은 지역 지도의 로컬 미터 좌표다. 원천의 자세 추정은
2차원 평면을 사용하고 `z = 0`이다. Flink는 `translation`의 동쪽·북쪽 값과 `location`의
지역 원점을 사용해 위경도를 구한다. [Flink의 변환 코드](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/geo/Enu.java)는
Python과 같은 반지름 6,378,137 m의 구면을 사용하도록 GeographicLib의 편평률을 0으로 설정한다.
Webots는 `values_str.source=webots`,
`coordinate_reference=wgs84`인 `ego_pose`의 `values_num.lat`·`lon`을 범위 확인 후 사용한다.
두 경로 모두 지도 좌표가 없거나 변환이 실패하면 원천 신호를 보존하고 지도 컬럼을 NULL로 둔다.
GeoJSON의 위치 배열 순서는 `[lon, lat]`다.

[ODD 경계](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/alert/GeoBounds.java)는 지역별로 위도와 경도의 최솟값과 최댓값을 지정한 직사각형이다.
경계선과 꼭짓점은 구역 안으로 판정한다. 위치나 해당 지역의 경계가 없으면 이탈·복귀를 판정하지 않는다.

[원점 정의](../simulation/nuscenes/geo.py) ·
[Flink 좌표 변환](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/geo/SignalPosition.java)

### 7.2 센서 좌표에서 차량·지도 좌표로

```mermaid
flowchart LR
    P["LiDAR 센서 좌표"] -->|"센서 외부 파라미터"| E["차량 좌표"]
    E -->|"관측 시각의 차량 자세"| G["지역 지도 좌표"]
    A["nuScenes 객체 박스"] --> G
    G -->|"지역 원점과 ENU 변환"| W["WGS84"]
```

누적 점군을 객체 박스와 비교할 때는 센서의 장착 회전·이동과 관측별 차량 자세를 순서대로
적용한다. 카메라에 투영할 때는 지도 좌표에서 카메라 좌표로 역변환한 뒤 초점거리·주점을 담은
3×3 내부 파라미터를 적용한다. MCAP는 원천별 센서 프레임과 캘리브레이션을 함께 보존한다.
Webots 센서와 차량의 기본 프레임은 FLU(전방·좌측·상방)이며 카메라의 광학 프레임은
RDF(우측·하방·전방)로 기록한다. [Webots 캘리브레이션](../simulation/webots/webots_source.py)

---

## 8. 데이터 검증과 원천 해석

### 8.1 객체 분포

mini 주석의 **23.1%**는 박스 안의 LiDAR 점 수가 0이다. 거리·가림의 영향을 받는 정상 값이다.
승용차와 성인 보행자가 전체 주석의 **66.8%**를 차지하므로 클래스별 결과를 비교할 때 관측 수를
함께 본다. 레이더는 원천 파일과 주석의 점 수를 보존한다.

### 8.2 장면 환경

`scene.description`은 자유 텍스트다. `after rain`은 강우 후를 의미하며 기록 당시의 강우 여부는
이 표현만으로 확인할 수 없다.

### 8.3 구현된 값 검사

| 대상 | 검사 기준 |
|---|---|
| 신호 속도 | `vehicle_speed`가 있으면 유한한 0 이상 값 |
| 신호 회전 | `rotation`, `q`, `orientation`의 4성분 벡터에 대해 유한한 노름과 `abs(norm - 1) ≤ 0.001` |
| 객체 박스 | 폭·길이·높이가 양수이며 회전 쿼터니언에 같은 노름 기준 적용 |
| 파일 참조 | 파일 크기·메시지 수가 양수, 체크섬은 ASCII 16진수 64자, 종료 시각이 시작 시각 이상, 유효 상태값 |
| 완성 객체 | 클립 모듈의 전용 워커가 객체를 읽어 선언한 크기·SHA-256과 대조 |

Flink 값 검사 실패는 `BUSINESS_RULE_FAILURE`로 기록한다. mini 조향각 범위는 §5.1의 원천
측정 기록으로 남긴다. 실시간 경보의 시간 역전 처리와 원본 파일 범위 확인은 각각의 처리 경로에서 수행한다. [Flink 검증 규칙](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/validate/Rules.java) ·
[업로드 검증](../backend/module-clip-upload/src/main/java/io/fleetsentinel/api/clip/storage/ClipObjectStore.java)

---

## 9. 저장 구조와 조회

### 9.1 차량 SQLite와 MCAP spool

| 저장소 | 데이터 | 보존 기준 |
|---|---|---|
| SQLite ring | 상세 신호·객체 메타데이터와 전송 선택용 시각 | 기본 1시간·256 MiB. 이력·전송·분석에 선택된 레코드는 필요한 동안 보존 |
| SQLite outbox | stream별 순번과 대기 레코드·배치 | 기본 대기 상한 256 MiB. 일치하는 application ACK가 온 범위만 삭제 |
| SQLite 명령·파일 manifest | 명령 결과, 원본 파일·범위·pin, 업로드 진행·receipt | 프로세스 재시작 후 선택·업로드·정리를 이어가는 데 사용 |
| MCAP spool | 회전 원본, 추출된 클립 | 보존 기한과 크기 상한을 적용하고 선택한 파일은 완료 receipt까지 pin |

SQLite는 WAL 모드와 트랜잭션으로 수용·순번·ACK 기록을 처리한다. outbox가 가득 차면
새 입력의 수용을 대기시키고 ACK로 공간이 생긴 뒤 재시도한다. 수용 전에 메모리에 대기 중인
데이터의 재공급은 원천 어댑터의 역할이다. [차량 SQLite 스키마](../edge/fleetsentinel_ingest/schema.sql)

일반 `mqtt_ingest.py edge`의 원본 spool 기본값은 1시간·128 GiB다. `replay_nuscenes.py`와
`webots_ingest.py` 데모의 기본 용량은 2 GiB다. 사건 예산은 기본적으로 원본 용량의 절반이며
보호 중인 파일·열린 파일의 추가 쓰기·추출 작업 공간을 함께 계산한다. 예산을 초과한 요청은
거절하고 이미 선택된 파일은 유지한다. 기간 제한은 파일 생성 시각, 구간 선택은 관측 시각을
사용한다. 원천 발생량 25.89 MiB/s 기준으로 30초는 약 777 MiB, 1시간은 약 91 GiB이며
이는 MCAP와 캘리브레이션 오버헤드를 제외한 크기다.
[원본 spool과 사건 용량](../edge/fleetsentinel_ingest/clips/store.py)

### 9.2 ClickHouse 테이블과 조회 뷰

| 적재 테이블 | 조회 뷰 | UTC 일 파티션 기준 | 용도 |
|---|---|---|---|
| `fleet.signals_raw` | `fleet.signals` | `sensor_time` | 신호 관측·최신 좌표·궤적 |
| `fleet.perception_raw` | `fleet.perception` | `sensor_time` | 장면의 주변 객체·분류·관측 상태 |
| `fleet.segments_raw` | `fleet.segments` | `t_start` | 시간 범위별 원본 클립 카탈로그 |

세 테이블의 엔진은 `ReplacingMergeTree(ingest_time)`, 정렬 키는 `(vehicle_id, boot_id, seq)`다.
Flink는 기본 4,096개 시퀀스 창으로 재전송 중복을 줄이고, 복구 중 다시 적재된 레코드는
조회 뷰의 `FINAL`에서 합친다. 신호·객체·클립을 조회하는 API는 이 뷰를 사용한다.

`DEDUP_WINDOW`는 양의 2의 거듭제곱이고 `BATCH_SIZE`는 1 이상이어야 한다.
창 크기를 바꿔 복구하면 키별 첫 입력에서 두 창에 공통으로 남은 수신 기록만 옮긴다.
창을 넓혀도 이전 창에서 이미 밀려난 기록은 복원할 수 없어 재전송이 다시 통과할 수 있다.

`dup_pressure`는 머지 전 중복 규모를 관찰하는 데 쓴다. `vehicle_progress`의 시퀀스 결번은
신호 행만 세므로 동일 stream의 객체 순번도 결번에 포함한다. DDL에 선언한 신호 보존 기한은 발생 시각 기준 10년이다.
[ClickHouse DDL](../infra/clickhouse/001-schema.sql) ·
[시퀀스 창](../flink-pipeline/src/main/java/io/fleetsentinel/pipeline/dedup/SeqWindow.java)

### 9.3 운행 통계와 사건 조회

관제 화면의 **운행 통계**는 차량·시간대별 ODD 이탈 시작, 비계획 정지, 필수 센서 이상,
상태 신호 미수신을 센다. ODD 지속과 복귀, 장애 해제는 새 사건 수에 포함하지 않는다.
미수신 사건의 시각은 마지막 유효 상태의 발생 시각이다. `detected_at_ms`는 별도로 보존하며
사건 상세에서는 같은 `eventId`의 최초 탐지 시각을 사용한다.
[경보 기록](../backend/module-telemetry-query/src/main/java/io/fleetsentinel/api/telemetry/application/AlertArchiveService.java) ·
[사건 조회](../backend/module-telemetry-query/src/main/java/io/fleetsentinel/api/telemetry/repository/IncidentRepository.java)

상태 관측 분은 `mission_active`가 0 또는 1인 `fleet_status`를 한 번 이상 관측한 차량·UTC 분의 수다.
그 분에 값 1을 한 번 이상 관측하면 임무 관측 분에 포함한다. 운행 시간과 가동률 계산에는
별도의 연속 기록이 필요하다. 운영과 시뮬레이션에서 같은 저장소를 쓰면 두 데이터의 통계가 합쳐진다.

`fleet.alerts`의 별도 Kafka 그룹이 원본 경보를 `operational_alerts_raw`에 기록하고
적재 실패 시 해당 오프셋을 재시도한다. 원본 경보와 `signals_raw`의 상태 관측은 각각
증분 Materialized View를 거쳐 `operational_rollup`에 집계 상태로 저장한다.
경보는 `uniqExactState(event_id)`, 분 관측은 `groupBitmapState`를 사용하므로 재시도 행도
집계·조회에서 한 건으로 합칠 수 있다. 경보는 수신 후 14일, 집계는 발생일 기준 365일 TTL이고
집계 행은 발생일 기준 30일 이후 일별로 병합된다. TTL은 백그라운드 머지에서 적용한다.
[ClickHouse 집계 DDL](../infra/clickhouse/001-schema.sql)

최근 1시간은 분별, 24시간·7일은 시간별, 30일·365일은 일별로 조회한다.
일별 조회는 병합 전 시간별 행과 일별 행의 집계 상태를 병합한다. 기존 ClickHouse에서는
`make ch-schema`로 DDL을 적용하고 `make ch-backfill-operations`로 기존 상태 관측을
재집계할 수 있다. 경보 아카이브는 Kafka에 남아 있는 오프셋을 기준으로 수집한다.
[운행 통계 쿼리](../backend/module-telemetry-query/src/main/java/io/fleetsentinel/api/telemetry/repository/OperationsRepository.java) ·
[재집계 SQL](../infra/clickhouse/backfill-operational-status.sql)

### 9.4 사건 MCAP와 라이브 화면

`service-api`의 라이브 모듈은 시청 세션, 카메라별 송출 상태, 차량별 명령 버전, 구간 저장 요청과
차량 응답을 클립 작업과 같은 [PostgreSQL 데이터베이스](../backend/module-live-control/src/main/resources/db/migration/V2__live_control.sql)에 기록한다. 현재는 한 인스턴스가 `command-service` 인증서로 MQTT에
연결해 명령을 보내고 응답을 받는다. 진행 중인 WebRTC 협상과 화면 표시용 최근 신호는 메모리에 둔다.
[시청 세션](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveSessions.java) ·
[명령과 응답](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveCommands.java)

API는 시청 중인 차량과 직전에 송출 중이던 차량의 명령만 갱신한다. 마지막 시청자가 떠나면 송출 중지 명령을 한 번 저장하고 차량이 응답할 때까지 유효기간 안에서 재전송한다. SSE는 연결할 때 확인한 세션을 사용하고 카메라·전송 경로 변경, 시청 중지, 유효기간 만료 시 다시 확인한다.

WebRTC 제안을 등록할 자리가 있으면 시청 세션의 연결 ID와 해당 차량의 명령을 한 트랜잭션에 저장한다. 협상이 취소되면 현재 연결 ID가 취소된 제안과 일치할 때만 지운다.
[명령 발행기](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveCommandDispatcher.java)는 대기 중인 명령을 등록 순서대로 최대 64건씩 조회하고, 브로커가 포화되면 다음 주기에 이어서 발행한다.

차량은 마지막에 적용한 라이브 명령의 버전을 재시작 후에도 기억한다. API는 현재 시각의 밀리초 값과 직전 버전에 1을 더한 값 중 큰 쪽을 다음 버전으로 저장한다. 기존 관제 서버의 낮은 순번이 차량에 남아 있어도 새 명령을 수락할 수 있고, 같은 시각에 명령이 겹치거나 시계가 뒤로 이동해도 순서가 유지된다.

구간 저장 요청은 시청 세션에 귀속된다. 동일 요청 ID로 다시 제출해도 차량 명령의 만료 시각은
연장되지 않는다. 카메라 전환 후 이전 구간을 다시 요청할 때는 원래 요청의 차량·카메라·시간 범위와
저장 모드를 유지한다. 같은 세션과 저장 요청에 대해 아직 응답을 받지 못한 유효한 상태 조회 명령이 있으면 API는 새 명령을 발행하지 않고 HTTP 202를 반환한다.
HTTP 대기 시간인 2초가 지난 뒤 수신한 실패·거절 응답은 다음 조회에서 한 번 전달한다. 완료 결과를 기록한 뒤에는 차량 연결이 끊겨도 해당 세션에서 조회할 수 있다.
[구간 저장·재시도](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveExports.java)

관제 화면에서 영상을 저장하면 선택한 카메라의 원시 메시지를, 분석 모드에서는 선택 범위의
카메라·LiDAR·레이더와 이용 가능한 주변 신호·객체를 MCAP로 묶는다. 원본 메시지는 기존
인코딩으로 복사한다. 분석 파일에 SQLite에서 병합한 `/context/signal`과
`/context/perception`은 Protobuf이며, 메시지 스키마를 `FileDescriptorSet`으로 내장한다.
[추출·분석 파일 생성](../edge/fleetsentinel_ingest/clips/exports.py) ·
[MCAP 신호 스키마](../edge/fleetsentinel_ingest/clips/signals.py)

nuScenes 실시간 재생은 위치·자세·속도·가속·IMU·조향·제동·페달·차량 상태 중 선별한 필드를
원본 MCAP에 채널별 최대 약 20 Hz로 기록하고 급제동 시작 관측을 별도로 남긴다.
Webots 원본의 `/signals/*`에는 위치·IMU·차량 상태를 JSON으로 적재하고 조향·제동 지령도 남긴다.
분석 파일은 원본에 이미 포함된 메시지와 선택한 SQLite 관측을 그대로 관측 시각에 배치한다.
[nuScenes 원본 신호](../simulation/nuscenes/nuscenes_runtime.py) ·
[Webots 원본 신호](../simulation/webots/webots_runtime.py)

라이브 경로는 WebRTC H.264다. 저장 MCAP의 카메라는 nuScenes의 JPEG 또는 Webots의
프레임별 BGRA/LZ4 같은 원천 인코딩을 유지한다. 화면은 표시 프레임의 촬영 시각 이전 또는 같은
시각의 MQTT 신호 중 가장 최근 값을 찾고, 1.5초를 넘으면 빈 값으로 표시한다.
제동은 Webots의 지령값과 nuScenes의 계측 압력(bar)을 각각의 단위로 표시한다.
[라이브 신호 규칙](../frontend/src/lib/liveSignals.ts) ·
[원천별 라이브 신호 단위](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveSignals.java)

---

## 10. 검증

아래는 기존 검증 기록이다. 원시 센서와 좌표를 다시 대조하려면 v1.0-mini 데이터가 필요하다. 재현 경로는 [변환·검증 실행 안내](../simulation/README.md#실행)를 따른다.

### 10.1 좌표 변환

mini 10장면의 좌표가 지도 범위에 들어왔고 거리 보존 오차는 0.014% 이하였다.
기존 변환식의 ENU↔WGS84 왕복 오차는 검사 점에서 최대 0.024 mm, 원점 1 m 이내에서는 약 3 mm였다.

현재 [Flink 좌표 회귀 테스트](../flink-pipeline/src/test/java/io/fleetsentinel/pipeline/geo/EnuParityTest.java)는
Python 기준 좌표 624건과의 위경도 차이가 각각 10⁻⁹도 이내인지 확인한다.
네 지도의 원점과 그 주변을 포함한 24개 지점에서 왕복 오차는 1 mm 미만이다.

### 10.2 원시 센서 파일 수

변환 전후의 파일 수는 센서별로 비교한다. MCAP에 담긴 키프레임과 스윕의 합이 원천 `sample_data`의 메시지 수와 일치해야 한다. [MCAP 변환 코드](../simulation/nuscenes/mcap_writer.py)에서 센서별 기록 방식을 확인할 수 있다.

### 10.3 박스 축과 점 개수

3D 박스 안의 LiDAR 포인트를 원천 주석의 `num_lidar_pts`와 비교했다. 76개 객체에서
**31,911개 포인트**가 일치했다. 박스 크기의 저장 순서는 `(width, length, height)`이며,
박스 로컬 x축이 길이 방향이므로 좌표 계산의 반크기는 `(length/2, width/2, height/2)`다.

### 10.4 추가 검증 범위

- full 데이터셋의 채널별 발생량과 조향각 범위.
- 나머지 7장면의 박스 내 포인트 수.
- nuScenes 레이더 PCD의 디코딩과 좌표 변환.

---

## 참고

- [시스템 설계](sdd.md) · [차량 데이터 수집과 재생](../simulation/README.md)
- [nuScenes 논문](https://arxiv.org/abs/1903.11027) · [공식 스키마](https://github.com/nutonomy/nuscenes-devkit/blob/master/docs/schema_nuscenes.md)
- [CAN bus 확장](https://github.com/nutonomy/nuscenes-devkit/blob/master/python-sdk/nuscenes/can_bus/README.md) · [지도 원점 좌표](https://github.com/nutonomy/nuscenes-devkit/blob/master/python-sdk/nuscenes/map_expansion/map_api.py)
