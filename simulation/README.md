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
