# 차량 데이터 수집과 재생

nuScenes 주행 기록을 재생하거나 Webots에서 주행 장면을 생성해 FleetSentinel의 차량 수집기를 실행한다. 차량은 신호를 SQLite에, 카메라·LiDAR·레이더 원본을 MCAP에 기록한다. 서버 연결 시 신호는 MQTT로 보내고, 사건이나 관제 요청으로 선택한 원본 구간은 HTTPS로 업로드한다.

## 실행

Python 3.12가 필요하다. 아래 명령은 저장소 루트에서 실행한다. 설치 스크립트가 nuScenes devkit과 Rerun에 필요한 NumPy 버전을 맞춘다.

```sh
bash simulation/setup-venv.sh
```

**nuScenes 재생.** `data/nuscenes/`에 `v1.0-trainval` 메타데이터와 `scene-0535`의 센서 파일을 준비한다. 다음 명령은 브로커 없이 장면을 한 번 재생한다.

```sh
make nuscenes-record
```

결과는 `data/nuscenes-edge/edge.sqlite`와 `data/nuscenes-edge/raw/`에 남는다. 같은 디렉토리로 다시 실행하면 마지막으로 기록한 지점에서 이어진다. 다른 장면은 `NUSCENES_ARGS`로 `--scene`과 새 `--state-dir`을 지정한다. MQTT 브로커로 전송할 때는 `make nuscenes-replay`에 장면·상태 경로와 접속 옵션(`--host`, `--ca`, `--cert`, `--key`)을 `NUSCENES_ARGS`로 전달한다.

**MCAP 변환과 재생.** nuScenes mini를 사용하는 경우, 다음 명령으로 세 장면을 변환한 뒤 Rerun에서 첫 장면을 열 수 있다.

```sh
cd simulation
.venv/bin/python scripts/convert_scenes.py --dataroot ../data/nuscenes --out ../data/mcap --scenes 3
.venv/bin/python scripts/replay_rerun.py ../data/mcap/scene-0061.mcap
```

센서별 데이터 형식과 발생량은 [데이터 설계](../docs/data-design.md)에 정리했다.

## 수동 MQTT 명령

`simulation/scripts/mqtt_ingest.py operator`는 격리된 테스트 브로커에서 수집 정책 변경, 이력 요청, 진단, 클립 요청과 상태 확인에 사용한다. 기본 EMQX 설정은 인증서의 CN을 클라이언트 ID로 사용한다. 같은 브로커에서 `command-service` 인증서를 쓰는 Spring 라이브 제어나 다른 수동 명령 도구가 실행 중이면 기존 연결이 끊기므로 함께 실행하지 않는다.

라이브 시청과 구간 저장·조회·재시도는 [Spring API](../backend/service-api/)가 처리한다. 수동 도구는 기존 SQLite에 남은 해당 명령을 재전송하지 않는다.

## Webots: nuScenes 기준 센서 구성

macOS에 Webots R2025a를 설치한다. 기본 경로는 `/Applications/Webots.app`이다. 저장소 루트에서 다음 명령으로 주행·제동·재출발 장면을 기록한다.

```sh
make simulator-demo
```

카메라 6대(각 12 Hz), 32채널 LiDAR 1대(20 Hz), 레이더 5대(각 13 Hz)를 시뮬레이션 시간에 맞춰 기록한다. 센서 장착 위치는 Webots 차량 모델을 따르며, 실제 실행 속도는 `data/webots-edge/result.json`의 `realtime_factor`에서 확인할 수 있다. 기록한 MCAP를 브라우저 재생용으로 변환하려면 `make simulator-viewer`를 실행한다.

## 코드 구성

- `webots/`에는 가상 차량과 센서, `nuscenes/`에는 주행 데이터 판독과 MCAP 변환 코드가 있다.
- `scripts/`에는 차량 재생과 시뮬레이터 실행 명령이 있다. 관제 세션과 WebRTC 협상은 [Spring API](../backend/service-api/)가 담당한다. `services/`는 로컬 데모와 통합 테스트가 함께 사용하는 서버를 실행하고 종료한다.
- 대시보드의 로컬 재생 데이터는 저장소 루트에서 `simulation/.venv/bin/python frontend/scripts/build_dashboard_fixture.py --dataroot data/nuscenes --out frontend/public/fixture`로 생성한다. 기본 데이터셋은 `v1.0-mini`이며 전체 학습 데이터는 `--version v1.0-trainval`을 지정한다. 생성한 JSON은 Git에서 제외한다.
- `frontend/scripts/build_replay_layouts.py`는 재생 화면 구성을 바꿀 때만 실행한다. 저장소 루트에서 `simulation/.venv/bin/python frontend/scripts/build_replay_layouts.py`로 생성한다.

## 테스트

한 번만 쓰는 성능 측정·장애 주입 스크립트와 실행 결과는 저장소 밖의 임시 디렉토리에 둔다. 변경 후에도 반복해서 확인해야 하는 기능은 해당 모듈의 회귀 테스트로 관리한다.

[차량 수집기 테스트](../edge/tests/)와 [시뮬레이션 테스트](tests/)를 구분한다. 저장소 루트에서 라이브 영상 의존성까지 설치하면 다음 명령으로 기본 테스트를 실행할 수 있다.

```sh
simulation/.venv/bin/python -m pip install -r simulation/requirements-live.txt
simulation/.venv/bin/python -m pytest -q edge/tests simulation/tests
```

차량 수집·전송은 `make mqtt-test`로, 센서 인코딩과 좌표 변환은 `make webots-test`로 따로 검증할 수 있다. 외부 서비스가 필요한 통합 테스트는 별도로 실행한다. `make mqtt-integration-test`는 Docker에서 브로커와 Kafka를 띄우고, `make live-routing-test`는 Chrome에서 P2P, TURN, MediaMTX 전환을 검증한다. `make live-upload-test`는 [데모 실행 환경](../README.md)에서 Webots 없이 시청 세션의 구간 저장 요청, MCAP 내용과 해시, Kafka 발행을 검사한다.

[전체 실행 명령](../Makefile) · [MQTT 전송 설계](../docs/sdd.md#413-전송-유실과-중복-처리)

### 카메라별 H.264 공유 인코딩

같은 카메라의 같은 화질을 보는 시청자는 인코딩한 영상 한 장을 공유한다. 차량은 원본을 한 번 읽어 필요한 화질만 만든다. RTP 패킷화, 암호화, 재전송과 RTCP 피드백은 연결별로 처리한다. 새로 참여하거나 화질을 바꾼 시청자는 키프레임부터 받는다. 가장 최근 영상만 보관하므로 느린 연결에 오래된 프레임이 쌓이지 않는다.

- 기본 화질은 최대 960×540이다. 연결별 목표가 800 kbps 미만으로 떨어지면 최대 640×360, 500 kbps의 저화질 영상을 만든다. 혼잡을 겪은 연결은 같은 카메라에서 가장 높은 목표의 75% 미만으로 떨어져도 저화질로 이동한다. 두 해상도는 촬영 시각 기록용 상단 16픽셀을 제외한 값이다.
- 기본 화질로 돌아올 때는 통상 950 kbps와 최고 목표의 85%를 모두 충족해야 한다. 설정 상한이 800~950 kbps라면 해당 상한에서 복귀한다. 같은 화질에 속한 연결 중 가장 낮은 목표에 맞춰 인코딩하며, 해당 화질의 마지막 시청자가 떠나면 인코더를 해제한다.
- 각 P2P·TURN 연결은 영상 패킷을 개별 송신한다. MediaMTX로 전환하면 카메라당 WHIP 송출 하나를 유지한다. 현재 중계 경로에는 WHEP 시청자별 화질 선택이 없다.

### 공유 업링크 혼잡에 따른 전환

- 차량은 1초 간격으로 연결별 RTCP 손실률, NACK 비율, RTT를 확인한다. 마지막 수신 보고의 손실률과 직전 측정 이후 누적 패킷 수로 계산한 손실률 중 큰 값을 사용한다. 손실률 또는 NACK 비율이 3% 이상이거나 RTT가 200 ms와 해당 연결의 최저 RTT + 120 ms를 모두 넘으면 송신 목표를 줄인다.
- 같은 카메라에서 두 연결 이상이 각각 자신의 피드백으로 송신 목표를 두 번 이상 낮추고 상한의 70% 미만인 상태를 유지하면 첫 하향 시점부터 5초 후 재확인한다. 손실률이나 NACK 비율이 15% 이상이거나 지연이 증가해 RTT가 500 ms 이상인 경우, 목표가 상한의 40% 미만이면 해당 혼잡 신호로부터 2초 후 재확인할 수 있다. 이 시간은 전환 완료 시간과 구분한다.
- 재확인 시 해당 연결들의 영상 송신 목표를 하향 전 수준까지 한 번 올린다. 전체 예산은 그대로 적용한다. 0.5~3초 사이에 각각 손실이 다시 감지되거나 혼잡 상태에서 RTT가 재확인 시작 이후의 최솟값보다 40 ms 넘게 늘어야 전환 대상으로 삼는다. 전환 시 목표를 다시 낮춰 기존 P2P와 새 WHIP 송출이 겹치는 구간의 부하를 줄인다.
- 차량은 MQTT `fleet/v1/{vehicle}/live/congestion`으로 즉시 알린다. 관제 서비스는 최근 5초 내 보낸 최신 명령과 스트림, 현재 연결 식별자를 검증하고 기존 연결과 새 송출에 각각 최소 100 kbps를 배분할 수 있을 때 전환한다. 브라우저는 SSE `route_changed`를 받으면 WHEP 연결을 시작한다. 각 브라우저가 첫 프레임을 확인한 뒤 해당 P2P 송출을 정리한다. 알림을 놓친 경우를 위해 기존 5초 주기 상태 동기화와 시청 세션 갱신도 유지한다.
- 같은 카메라를 두 명 이상 시청하고 WebRTC 연결이 살아 있으면 브라우저는 지연이나 프레임 중단이 6초간 지속될 때 재접속한다. 혼잡 판정 도중 연결 교체로 RTCP 이력이 사라지는 것을 줄이기 위한 유예다. 단독 시청과 연결 실패 시에는 기존 재시도 기준을 유지한다.
