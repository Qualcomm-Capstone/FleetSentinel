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

**MCAP 변환과 재생.** nuScenes mini를 사용하는 경우, 다음 명령으로 세 장면을 변환하고 원본과 대조한 뒤 Rerun에서 첫 장면을 열 수 있다.

```sh
cd simulation
.venv/bin/python scripts/convert_scenes.py --dataroot ../data/nuscenes --out ../data/mcap --scenes 3
.venv/bin/python scripts/verify_mcap.py ../data/mcap ../data/nuscenes
.venv/bin/python scripts/replay_rerun.py ../data/mcap/scene-0061.mcap
```

`simulation/`에서 `.venv/bin/python scripts/measure_dataset.py --dataroot ../data/nuscenes`를 실행하면 mini 데이터의 채널별 발생률과 크기를 확인할 수 있다. [측정 결과와 데이터 형식](../docs/data-design.md)

## Webots: nuScenes 기준 센서 구성

macOS에 Webots R2025a를 설치한다. 기본 경로는 `/Applications/Webots.app`이다. 저장소 루트에서 다음 명령으로 주행·제동·재출발 장면을 기록한다.

```sh
make simulator-demo
```

카메라 6대(각 12 Hz), 32채널 LiDAR 1대(20 Hz), 레이더 5대(각 13 Hz)를 시뮬레이션 시간에 맞춰 기록한다. 센서 장착 위치는 Webots 차량 모델을 따르며, 실제 실행 속도는 `data/webots-edge/result.json`의 `realtime_factor`에서 확인할 수 있다. 기록한 MCAP를 브라우저 재생용으로 변환하려면 `make simulator-viewer`를 실행한다.

## 테스트

[테스트](../tests/)는 [차량 수집기](../edge/fleetsentinel_ingest/)를 직접 불러온다. 저장소 루트에서 라이브 영상 의존성까지 설치하면 다음 명령으로 기본 테스트를 실행할 수 있다.

```sh
simulation/.venv/bin/python -m pip install -r simulation/requirements-live.txt
simulation/.venv/bin/python -m pytest -q tests
```

차량 수집·전송은 `make mqtt-test`로, 센서 인코딩과 좌표 변환은 `make webots-test`로 따로 검증할 수 있다. 외부 서비스가 필요한 통합 테스트는 별도로 실행한다. `make mqtt-integration-test`는 Docker에서 브로커와 Kafka를 띄우고, `make live-routing-test`는 Chrome에서 P2P, TURN, MediaMTX 전환을 검증한다.

[전체 실행 명령](../Makefile) · [MQTT 전송 설계](../docs/sdd.md#413-전송-유실과-중복-처리)

### 카메라별 H.264 공유 인코딩

같은 카메라의 같은 화질을 보는 시청자는 인코딩한 영상 한 장을 공유한다. 차량은 원본을 한 번 읽어 필요한 화질만 만든다. RTP 패킷화, 암호화, 재전송과 RTCP 피드백은 연결별로 처리한다. 새로 참여하거나 화질을 바꾼 시청자는 키프레임부터 받는다. 가장 최근 영상만 보관하므로 느린 연결에 오래된 프레임이 쌓이지 않는다.

- 기본 화질은 최대 960×540이다. 연결별 목표가 800 kbps 미만으로 떨어지면 최대 640×360, 500 kbps의 저화질 영상을 만든다. 혼잡을 겪은 연결은 같은 카메라에서 가장 높은 목표의 75% 미만으로 떨어져도 저화질로 이동한다. 두 해상도는 촬영 시각 기록용 상단 16픽셀을 제외한 값이다.
- 기본 화질로 돌아올 때는 통상 950 kbps와 최고 목표의 85%를 모두 충족해야 한다. 설정 상한이 800~950 kbps라면 해당 상한에서 복귀한다. 같은 화질에 속한 연결 중 가장 낮은 목표에 맞춰 인코딩하며, 해당 화질의 마지막 시청자가 떠나면 인코더를 해제한다.
- 각 P2P·TURN 연결은 영상 패킷을 개별 송신한다. MediaMTX로 전환하면 카메라당 WHIP 송출 하나를 유지한다. 현재 중계 경로에는 WHEP 시청자별 화질 선택이 없다.

`make live-cpu-test`는 동일한 움직임이 있는 960×540 합성 영상을 약 20 fps로 공급하고 소프트웨어 H.264 목표를 1 Mbps로 고정한다. P2P 시청자를 1명부터 3명까지 늘리며 매번 5초간 준비한 뒤 8초씩 세 번 측정한다. 프로세스 CPU는 `time.process_time()` 증가량을 경과 시간으로 나눈 백분율이다. 논리 코어 하나를 전부 쓰면 100%다. 같은 Python 프로세스에서 실행한 영상 공급과 관제 처리도 포함하고 별도 프로세스인 Chrome, Spring, 브로커 등은 제외한다. 매 구간에서 인코더 수와 인코딩 횟수, 각 브라우저가 디코딩한 FPS를 출력한다.

`make live-congestion-test`에는 시청자 한 명의 경로만 제한하는 실험도 포함한다. 두 브라우저가 960픽셀 너비로 재생하는 것을 확인하고, 두 번째 브라우저의 수신 SSRC로 식별한 차량 측 ICE 연결에만 16초간 500 kbps 제한을 건다. 첫 화면이 960픽셀을 유지하고 마지막 8초 동안 두 번째 화면만 640픽셀로 재생되는지 확인한다. 두 연결의 SSRC와 P2P 경로가 유지되고 양쪽 화면의 디코딩 프레임 수가 증가해야 한다. 두 번째 시청자가 나가면 저화질 인코더가 사라지는지도 검사한다.

### 공유 업링크 제한 실험

[라이브 영상 실행 환경](../README.md#로컬-실행)을 준비한 뒤 저장소 루트에서 `make live-congestion-test`를 실행한다. Chrome 시청자 두 명이 같은 카메라를 P2P로 보고 있는 상태에서 차량의 영상 패킷에만 합산 1.1 Mbps 제한을 건다. 테스트용 전송 큐는 대기 시간이 550 ms를 넘는 패킷을 버린다. 전환 중 새로 만들어지는 WHIP 송출도 이 큐를 공유한다. 시스템 네트워크 설정은 바꾸지 않는다.

- 차량의 설정 예산은 6 Mbps, 연결당 목표는 2 Mbps다. 시청자 수와 설정 예산을 유지하므로 신규 시청 시 예산 초과 정책과 분리해 검증할 수 있다.
- 차량은 1초 간격으로 연결별 RTCP 손실률, NACK 비율, RTT를 확인한다. 마지막 수신 보고의 손실률과 직전 측정 이후 누적 패킷 수로 계산한 손실률 중 큰 값을 사용한다. 손실률 또는 NACK 비율이 3% 이상이거나 RTT가 200 ms와 해당 연결의 최저 RTT + 120 ms를 모두 넘으면 송신 목표를 줄인다.
- 같은 카메라에서 두 연결 이상이 각각 자신의 피드백으로 송신 목표를 두 번 이상 낮추고 상한의 70% 미만인 상태를 유지하면 첫 하향 시점부터 5초 후 재확인한다. 손실률이나 NACK 비율이 15% 이상이거나 지연이 증가해 RTT가 500 ms 이상인 경우, 목표가 상한의 40% 미만이면 해당 혼잡 신호로부터 2초 후 재확인할 수 있다. 이 시간은 전환 완료 시간과 구분한다.
- 재확인 시 해당 연결들의 영상 송신 목표를 하향 전 수준까지 한 번 올린다. 전체 예산은 그대로 적용한다. 0.5~3초 사이에 각각 손실이 다시 감지되거나 혼잡 상태에서 RTT가 재확인 시작 이후의 최솟값보다 40 ms 넘게 늘어야 전환 대상으로 삼는다. 전환 시 목표를 다시 낮춰 기존 P2P와 새 WHIP 송출이 겹치는 구간의 부하를 줄인다.
- 차량은 MQTT `fleet/v1/{vehicle}/live/congestion`으로 즉시 알린다. 관제 서비스는 최근 5초 내 보낸 최신 명령과 스트림, 현재 연결 식별자를 검증하고 기존 연결과 새 송출에 각각 최소 100 kbps를 배분할 수 있을 때 전환한다. 브라우저는 SSE `route_changed`를 받으면 WHEP 연결을 시작한다. 각 브라우저가 첫 프레임을 확인한 뒤 해당 P2P 송출을 정리한다. 알림을 놓친 경우를 위해 기존 5초 주기 상태 동기화와 시청 세션 갱신도 유지한다.
- 같은 카메라를 두 명 이상 시청하고 WebRTC 연결이 살아 있으면 브라우저는 지연이나 프레임 중단이 6초간 지속될 때 재접속한다. 혼잡 판정 도중 연결 교체로 RTCP 이력이 사라지는 것을 줄이기 위한 유예다. 단독 시청과 연결 실패 시에는 기존 재시도 기준을 유지한다.

테스트는 10초간 정상 송출을 확인한 뒤 제한을 건다. 1초 제한 실험은 550 ms 대기 큐까지 채울 수 있도록 직전 1초의 합산 송신량이 2.1 Mbps 이상이 될 때까지 최대 24초를 더 기다린다. 지속 제한에서는 제한 시작부터 관제 서비스의 전환 결정까지, 그리고 두 브라우저 모두 MediaMTX로 재생하고 차량에 WHIP 송출 하나만 남을 때까지 걸린 시간을 출력한다.

일시 장애는 1초와 2초 동안 각각 1.1 Mbps로 제한하는 경우와 2초간 차량의 SRTP·SRTCP 패킷을 전부 버리는 경우로 나눈다. ICE·DTLS와 MQTT 연결은 유지한다. 복구 12초 후 P2P 재생을 확인하고 이어지는 8초까지 불필요한 전환이 없는지 검사한다. 모든 경우에 마지막 8초간 두 화면의 프레임 수가 증가해야 한다. 이 정책은 RTCP 기반으로 혼잡을 추정하므로 회선 최대 속도를 직접 측정하지 않는다.
