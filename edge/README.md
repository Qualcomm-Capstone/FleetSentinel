# FleetSentinel Edge Agent

FleetSentinel Edge Agent는 차량의 주행 신호와 센서 원본을 수집하고 관제센터에 라이브 영상을 전송합니다. 주행 신호는 SQLite에 기록하고, 원본 녹화를 사용하면 영상과 센서 데이터를 MCAP 파일에 저장합니다. 연결이 복구되면 저장 확인을 받지 못한 신호와 사건 구간에 해당하는 파일을 전송합니다.

[아키텍처](#에이전트-아키텍처와-데이터-흐름) · [이벤트 보존](#이상-이벤트-발생-시-신호와-원본-보존) · [저장 확인과 재전송](#kafka-저장-확인과-mqtt-재전송) · [라이브 영상](#webrtc-연결-방식과-mediamtx-전환-조건) · [신호 복구](#재시작-후-신호-복구-범위) · [차량 배포](#차량-배포와-센서-연동) · [장애 진단](#전송-지연-진단)

## 에이전트 아키텍처와 데이터 흐름

```mermaid
flowchart TB
    subgraph vehicle["차량 · Edge Agent"]
        S["속도 · 위치 · 차량 상태"] --> T
        C["카메라 · LiDAR · 레이더"] --> R
        C --> V
        T["수집 정책"] --> Q[("SQLite<br/>신호 이력과 전송 대기열")]
        R[("MCAP<br/>센서 원본")] --> U["사건 구간 선택"]
        V["최신 카메라 프레임"] --> E["미리보기 인코딩"]
    end
    Q -->|MQTT| I["수집 서비스 → Kafka"]
    U -->|HTTPS 분할 업로드| O["객체 저장소"]
    E -->|WebRTC| B["관제 화면"]
```

주행 신호와 사건 영상은 통신 복구 후에도 전송할 수 있도록 보관합니다. 라이브 영상은 지연을 줄이기 위해 최신 프레임을 우선합니다.

| 경로 | 차량에서 하는 일 | 전송이 끝나는 시점 |
| --- | --- | --- |
| 주행 신호 | 선택한 채널의 신호를 묶어 전송합니다. | 수집 서비스가 배치 전체의 Kafka 저장을 확인할 때 |
| 원본 클립 | 사건 구간과 겹치는 파일을 삭제 대상에서 빼고, 객체 저장소에 직접 올립니다. | 클립 서비스가 파일 검증과 Kafka 참조 발행을 마치고 차량이 `COMPLETED` 결과를 저장할 때 |
| 라이브 영상 | 카메라의 최신 프레임을 미리보기용으로 인코딩합니다. | 해당 화면의 시청 수요가 사라지거나 영상 공급이 끝날 때 |

관제센터는 MQTT로 차량에 명령을 보냅니다. 예를 들어 관제자가 과거 영상을 요청하면 차량은 **요청 정보만 MQTT로 교환**하고 파일 본문은 HTTPS로 보냅니다. 라이브 화질이 낮아져도 차량에 저장한 원본의 해상도는 그대로입니다.

> **입력 형식과 장치 연동 범위**
>
> 독립 실행 시 표준 입력 또는 FIFO(이름 있는 파이프)로 JSON 신호를 받고, 녹화된 MCAP 파일을 원본 센서 입력으로 재생할 수 있습니다. 실제 CAN 버스와 카메라는 차량별 어댑터가 필요합니다. Webots와 nuScenes는 시뮬레이터 안에서 같은 에이전트를 실행합니다.

## 이상 이벤트 발생 시 신호와 원본 보존

기본 정책은 새 이상 이벤트가 발생하면 직전 30초의 주행 신호를 보존합니다. 원본 녹화를 켜 두면 사건 전 10초부터 사건 후 20초까지의 센서 원본도 보존 대상으로 지정합니다.

아래는 터널에서 통신이 끊긴 차량의 센서 어댑터가 **14시 03분 20초**에 급제동을 감지해 `anomaly=true`로 표시한 예입니다.

| 시점 | 에이전트가 하는 일 |
| --- | --- |
| 평상시 | 주행 신호를 SQLite에 기록합니다. 예제 설정은 `ego_pose`와 `fleet_status`를 500ms 주기로 모아 보냅니다. |
| 급제동 감지 | 해당 신호를 `event` 전송 대기열에 즉시 넣습니다. 새 이상 상황이 시작되면 직전 30초 동안 차량이 수신한 신호 이력도 `history`로 보낼 수 있게 보존합니다. |
| 원본 구간 선택 | 센서 시각 기준 **14시 03분 10초부터 14시 03분 40초 직전까지**의 구간을 지정합니다. 이미 녹화한 10초와 이후 녹화할 20초가 포함됩니다. |
| 통신 복구 | 저장 확인을 받지 못한 배치를 다시 보냅니다. 선택한 원본 파일은 별도 업로드 작업이 처리합니다. |

신호 이력은 **차량이 신호를 받은 시각**, 원본 구간은 **센서가 관측한 시각**으로 찾습니다. 어댑터가 신호를 늦게 전달해도 영상은 실제 사건 시점에 맞춰 찾을 수 있습니다. 신호와 카메라의 시계가 어긋나면 이 구간도 어긋납니다.

## Kafka 저장 확인과 MQTT 재전송

```mermaid
sequenceDiagram
    participant A as 차량
    participant M as MQTT 브로커
    participant S as 수집 서비스
    participant K as Kafka
    A->>A: SQLite에 전송 배치 보관
    A->>M: 신호 배치 발행
    M-->>A: PUBACK
    Note over A,M: 차량은 배치를 계속 보관
    M->>S: 배치 전달
    S->>K: 레코드 기록
    K-->>S: 배치 전체 저장 성공
    S->>M: 저장 확인 발행
    M-->>A: application ACK
    A->>A: 일치하는 대기 항목만 삭제
```

`PUBACK`은 브로커가 메시지를 받았다는 뜻입니다. 차량은 수집 서비스의 **저장 확인(application ACK)** 메시지에 담긴 차량 ID, 세션, 스트림, 배치 ID와 순번 범위까지 대조합니다. 이 확인은 Kafka 쓰기까지 보장합니다. 이후 Flink 처리와 관제 화면 반영은 별도 단계입니다.

Kafka에 저장된 직후 연결이 끊겨 마지막 확인이 사라지면 차량은 같은 배치를 다시 보냅니다. 그래서 서버에서는 같은 신호가 두 번 도착할 수 있습니다. 재시작할 때도 **같은 차량의 SQLite 파일**을 열어야 미확인 배치를 이어서 보냅니다.

<details>
<summary>신호 전송 정책과 MQTT 토픽</summary>

- `batch`는 선택한 채널에서 수집한 신호를 모아 보냅니다. `normal_ms = 500`은 전송 주기입니다. 센서가 50ms마다 생산한 값을 500ms마다 한 건씩만 남기지는 않습니다.
- `sampled`는 보고 주기가 지났거나 설정한 변화량과 최소 간격을 충족하는 신호 등을 골라 보냅니다. 로컬에는 전송 대상으로 고르지 않은 신호도 기록합니다.
- 한 배치에는 같은 스트림의 연속된 순번을 최대 128건, 전체 64KiB까지 넣습니다. `event`는 이상 신호, `status`는 일반 보고, `history`는 과거 이력입니다.
- 관제에서 받은 정책은 SQLite에 저장합니다. 같은 DB로 재시작하면 저장된 정책이 TOML의 초기 정책보다 우선합니다.

아래 경로 앞에는 공통으로 `fleet/v1/{vehicle_id}/`가 붙습니다.

| 방향 | 토픽 | 내용 |
| --- | --- | --- |
| 차량 → 수집 서비스 | `up/{stream}` | Protobuf 신호 배치 |
| 수집 서비스 → 차량 | `ack/{stream}` | Kafka 저장 확인 |
| 관제 → 차량 | `command` | 정책 변경, 이력·클립 요청, 라이브 설정 |
| 차량 → 관제 | `reported` | 명령 적용 결과 |
| 차량 ↔ 클립 서비스 | `clip/request`, `clip/response` | 업로드 작업 생성, 전송 URL, 완료 확인 |

[메시지 계약](fleetsentinel_ingest/mqtt_contract.py) · [서버 저장 확인](../backend/service-telemetry-ingestion/src/main/java/io/fleetsentinel/ingestion/application/TelemetryIngestionService.java) · [전체 데이터 설계](../docs/data-design.md)

</details>

## WebRTC 연결 방식과 MediaMTX 전환 조건

차량이 같은 전방 영상을 세 명에게 각각 2Mbps로 보내면 차량의 목표 송신량은 약 6Mbps입니다. 같은 화질을 보는 세 사람이 H.264 인코딩 결과를 공유해도 **차량에서 나가는 전송은 세 번**입니다. MediaMTX가 영상을 받아 나눠 주면 전환이 끝난 뒤 차량은 해당 카메라 영상을 한 번만 보냅니다.

```mermaid
flowchart TB
    subgraph relay["서버에서 영상 분배"]
        direction TB
        B["차량"] -->|WHIP · 한 번 송출| M["MediaMTX"]
        M -->|WHEP| P["시청자 1"]
        M -->|WHEP| Q["시청자 2"]
    end
    subgraph peer["시청자별 연결"]
        direction TB
        A["차량"] -->|P2P| X["시청자 1"]
        A -->|중계 경로| T["TURN"]
        T --> Y["시청자 2"]
    end
```

| 상황 | 선택하는 경로와 이유 |
| --- | --- |
| 직접 연결이 가능한 경우 | 시그널링을 설정하면 차량과 브라우저가 WebRTC 연결을 협상합니다. 직접 통신할 수 있으면 P2P로 보냅니다. |
| 방화벽이나 NAT 때문에 직접 연결이 어려운 경우 | TURN을 구성했다면 차량과 브라우저가 연결을 협상할 때 TURN 서버를 경유할 수 있습니다. 이때도 차량은 시청자마다 따로 보냅니다. |
| 한 사람의 네트워크만 느린 경우 | 해당 연결의 목표 비트레이트를 낮추고, 필요하면 저화질 인코딩으로 분리합니다. |
| 같은 카메라에 시청자가 추가돼 차량 송신 예산을 넘는 경우 | 관제 서비스가 해당 카메라를 MediaMTX로 전환합니다. 시그널링을 생략한 구성에서는 처음부터 MediaMTX를 씁니다. |
| 같은 카메라의 두 연결 이상에서 혼잡이 지속되는 경우 | 차량이 손실률과 왕복 지연을 관찰하고 전송률을 다시 높여 혼잡을 확인합니다. 관제 서비스는 전환 중 두 경로를 유지할 여유가 있으면 MediaMTX로 전환합니다. |

차량이 MediaMTX에 영상을 보내는 구간을 **WHIP**, 브라우저가 MediaMTX에서 영상을 받는 구간을 **WHEP**라고 표시했습니다. 전환 중에는 기존 연결도 잠시 유지합니다. 각 브라우저가 새 경로에서 첫 프레임을 받았다고 알리면 해당 브라우저의 기존 연결을 정리합니다. 이 구간에는 차량 송신량이 일시적으로 늘 수 있습니다.

[경로 선택 조건](../backend/module-live-control/src/main/java/io/fleetsentinel/api/live/application/LiveSessions.java) · [혼잡 판단](fleetsentinel_ingest/live/rate.py) · [라이브 데모 실행](../README.md)

## 재시작 후 신호 복구 범위

에이전트는 재시작하면 **SQLite에 저장한 신호부터 전송을 재개합니다.** 메모리에만 남아 있던 신호는 센서 어댑터가 다시 보내야 합니다.

| 종료 직전 상태 | 신호가 있는 곳 | 재시작 후 처리 |
| --- | --- | --- |
| `unadmitted` · 로컬 저장 대기 | 메모리 | 센서 어댑터에서 다시 수신해야 합니다. |
| `scheduled` · 전송 시점 대기 | SQLite | 수집 정책에 따라 전송할 신호를 고릅니다. |
| `pending_ack` · 서버 저장 확인 대기 | SQLite | MQTT 연결이 복구되면 전송합니다. 이미 보낸 배치도 저장 확인이 없으면 다시 보냅니다. |

종료 신호를 받으면 에이전트는 새 입력을 멈추고 이미 읽은 신호의 저장을 최대 5초간 재시도합니다. 입력 파이프에 남아 있는 신호는 읽지 않습니다.

<details>
<summary>로컬 검증 · 재시작 후 미전송 신호 확인</summary>

Linux 또는 macOS에서 Python 3.11 이상을 사용합니다. 저장소 루트에서 아래 명령을 같은 터미널에 순서대로 실행합니다. 예제 설정은 오프라인 모드이며 임시 디렉터리에 새 DB를 만듭니다.

**1. 에이전트 설치와 설정 검증**

```sh
python3 -m venv edge/.venv
edge/.venv/bin/python -m pip install ./edge
agent=edge/.venv/bin/fleetsentinel-agent
demo=$(mktemp -d)
cp edge/config.example.toml "$demo/agent.toml"
"$agent" validate --config "$demo/agent.toml"
```

**2. 첫 실행에서 속도 신호 한 건 저장**

```sh
"$agent" run --config "$demo/agent.toml" <<'JSONL'
{"scene_id":"trip-1","channel":"ego_pose","sensor_time":1000000,"log_time":1000000,"values_num":{"speed_mps":8.4},"values_str":{},"values_vec":{}}
JSONL
```

표준 입력이 끝나면 프로세스가 종료됩니다. 다음 실행에서는 새 신호를 넣지 않습니다.

**3. 전송 주기 500ms가 지난 뒤 같은 DB로 재시작**

```sh
sleep 1
"$agent" run --config "$demo/agent.toml" </dev/null
"$agent" status --config "$demo/agent.toml"
```

**예상 결과는 `scheduled=0`, `pending_ack=1`입니다.** 첫 실행에서 저장한 신호가 두 번째 실행에서 서버의 저장 확인을 기다리고 있습니다. 오프라인이므로 실제 서버 전송은 일어나지 않습니다.

두 번째 실행도 표준 입력이 끝나 종료됩니다. 이때 `state=stopped`가 표시되고 `status`는 종료 코드 1을 반환합니다. 실행 중일 때만 0을 반환합니다.

</details>

## 차량 배포와 센서 연동

차량에서는 에이전트를 **systemd 서비스**로 실행합니다. 부팅 시 자동으로 시작하고 비정상 종료 시 재시작합니다.

센서 어댑터는 에이전트가 만든 FIFO(이름 있는 파이프)에 주행 신호를 씁니다. 두 프로세스가 독립적으로 실행되므로 어댑터가 재시작하는 동안에도 에이전트는 미전송 신호를 보내고 관제 명령을 처리합니다.

차량마다 **차량 ID, 인증서, DB, FIFO**를 따로 지정합니다. 이미 사용 중인 DB나 FIFO를 지정하면 두 번째 에이전트는 시작되지 않습니다.

<details>
<summary>필수 설정 · systemd 서비스와 MQTT 인증서</summary>

**1. 서비스 설치**

Linux에 `fleetsentinel` 사용자와 같은 이름의 그룹을 준비합니다. 저장소 루트에서 [systemd 유닛](deploy/fleetsentinel-agent.service)이 사용하는 경로에 설치합니다.

```sh
sudo python3 -m venv /opt/fleetsentinel
sudo /opt/fleetsentinel/bin/python -m pip install ./edge
sudo install -d -m 0750 -g fleetsentinel /etc/fleetsentinel
sudo install -m 0644 edge/deploy/fleetsentinel-agent.service /etc/systemd/system/
```

**2. 차량별 설정 파일 작성**

`/etc/fleetsentinel/agent.toml`에 다음 내용을 저장합니다. 실제 브로커 주소와 차량 인증서 경로를 지정하고 서비스 계정에 설정과 개인 키를 읽을 권한을 줍니다. [예제 설정](config.example.toml)을 복사했다면 `offline = true`를 제거합니다.

```toml
[agent]
vehicle = "vehicle-1"
database = "/var/lib/fleetsentinel-agent/edge.sqlite"
fifo = "/run/fleetsentinel-agent/signals.fifo"

[mqtt]
host = "mqtt.example.org"
port = 8883
ca = "/etc/fleetsentinel/pki/ca.crt"
cert = "/etc/fleetsentinel/pki/vehicle-1.crt"
key = "/etc/fleetsentinel/pki/vehicle-1.key"
```

**3. 서비스 시작과 연결 확인**

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now fleetsentinel-agent
sudo systemctl status fleetsentinel-agent
```

서비스 시작 전에 `validate --service`가 FIFO 설정과 인증서 파일을 검사합니다. 시작 후에는 아래 [전송 지연 진단](#전송-지연-진단)의 상태 명령으로 `state=running`과 `mqtt_online=true`를 확인합니다.

**4. 센서 어댑터 연결**

어댑터를 `fleetsentinel` 계정으로 실행하고 위에서 지정한 `/run/fleetsentinel-agent/signals.fifo`에 한 줄에 한 건씩 JSON을 씁니다. `sensor_time`과 `log_time`의 단위는 마이크로초입니다. 이상 이벤트는 일반 신호를 `signal`에 넣고 `anomaly`를 `true`로 설정합니다.

```json
{"signal":{"scene_id":"trip-1","channel":"ego_pose","sensor_time":1000000,"log_time":1000000,"values_num":{"speed_mps":8.4},"values_str":{},"values_vec":{}},"anomaly":true}
```

</details>

<details>
<summary>저장 용량 · 신호 이력과 원본 파일의 기본 한도</summary>

| 저장 대상 | 기본값 | 조정할 설정 |
| --- | --- | --- |
| 최근 신호 이력 | 1시간, 256MiB | `agent.retention_ms`로 보존 시간 조정 |
| 저장 확인 대기 데이터 | 256MiB | `agent.max_pending_bytes` |
| SQLite 본체 | 2GiB | `agent.max_db_bytes` |
| MCAP 원본 파일 | 1시간, 128GiB | `raw.retention_us`, `raw.max_bytes` |

SQLite 본체 한도 외에 WAL과 MCAP 파일을 위한 공간도 필요합니다. 전송이나 추출에 필요한 데이터는 보존 기한이 지나도 보호합니다. 기본 설정에서는 MCAP 용량의 절반을 사건 관련 파일 보존과 클립 추출에 사용합니다.

</details>

<details>
<summary>선택 기능 · MCAP 재생과 WebRTC 라이브 송출</summary>

- **MCAP 재생**은 [예제 설정](config.example.toml)의 `[raw]`에서 지정합니다. `sources`에는 관리 디렉터리 `root` 밖의 파일을 넣습니다. 재시작하면 입력 파일을 처음부터 재생합니다. 미전송 신호를 이어 보내는 SQLite 복구와 동작이 다릅니다.
- **라이브 송출**은 저장소 루트에서 `sudo /opt/fleetsentinel/bin/python -m pip install './edge[live]'`로 설치합니다. 독립 실행 시 MQTT, 카메라가 담긴 MCAP, `live.media_url`이 필요합니다. P2P를 사용하려면 관제 API에 `LIVE_DIRECT=true`를 설정하고 차량의 `live.signaling_url`에 같은 API 주소를 지정합니다.
- **기존 WAL 기반 업로드에서 이전**할 때는 `raw.legacy_wal`에 이전 경로를 지정해 미완료 업로드가 있는지 확인합니다.

</details>

## 전송 지연 진단

관제 화면에 새 신호가 보이지 않으면 먼저 차량에서 아래 명령을 실행합니다. 상태 파일은 2초마다 갱신되므로 몇 초 간격으로 두 번 조회해 **어느 단계의 대기 건수가 늘어나는지** 비교합니다.

```sh
sudo -u fleetsentinel /opt/fleetsentinel/bin/fleetsentinel-agent status \
  --config /etc/fleetsentinel/agent.toml
```

예를 들어 **`pending_ack`가 12건에서 47건으로 증가**했다면 서버의 저장 확인을 기다리는 신호가 35건 늘어난 것입니다. 다음으로 MQTT 연결 상태를 확인합니다.

- `mqtt_online=false`이면 차량의 오프라인 설정, 네트워크, 브로커 주소와 인증서를 점검합니다.
- `mqtt_online=true`이면 수집 서비스의 Kafka 쓰기 오류와 차량의 `ack/{stream}` 구독 권한을 확인합니다.

| 그 밖의 증상 | 점검할 항목 |
| --- | --- |
| `state=stale` | 상태 파일이 10초 넘게 갱신되지 않았습니다. 프로세스가 실행 중인지, 상태 디렉터리에 쓸 수 있는지 확인합니다. |
| `rejected` 증가 | 센서 어댑터가 보내는 JSON의 필수 필드, 타입, 한 줄 크기 제한(64KiB)을 확인합니다. |
| `blocked=true`, `unadmitted` 누적 | 디스크 여유 공간과 SQLite 한도를 확인합니다. 저장 전 신호가 남아 있으므로 재시작에 주의합니다. |
| `scheduled` 누적 | 전송 주기와 대기열 용량을 확인합니다. 관제에서 받은 정책이 초기 설정보다 우선하므로 `policy_version`도 확인합니다. |
| 대기 건수가 모두 0인데 화면이 갱신되지 않음 | 해당 채널이 전송 대상인지 확인한 뒤 Flink 처리와 조회 저장소를 점검합니다. |

서비스 시작 오류와 저장 실패 기록은 `sudo journalctl -u fleetsentinel-agent -f`로 확인합니다.
