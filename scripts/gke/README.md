# FleetSentinel GKE 실험 환경

[서비스 맵](http://127.0.0.1:13000/d/fleet-map/fleetsentinel-c2b7-service-map?kiosk&theme=light) · [Flink 개요](http://127.0.0.1:13000/d/flink-overview/flink-overview) · [서브태스크](http://127.0.0.1:13000/d/flink-subtasks/flink-subtasks) · [검증 결과](http://127.0.0.1:13000/d/flink-validation/flink-validation)

[최초 배포와 업그레이드, 장애 복구, 인증서 갱신](OPERATIONS.md)

## 배포 YAML 위치

GKE는 [앱 오버레이](../../k8s/overlays/gke/kustomization.yaml)와 [모니터링 오버레이](../../k8s/overlays/gke/monitoring/kustomization.yaml)로 구성한다.
공통 리소스와 GKE에서 달라지는 값을 Kustomize가 조합한다.

| 바꾸려는 항목 | YAML |
| --- | --- |
| Flink 공통 서비스, Deployment, 제출 Job | [base/flink.yaml](../../k8s/base/flink.yaml) |
| JobManager 메모리와 플러그인 | [patches/jobmanager.yaml](../../k8s/overlays/gke/patches/jobmanager.yaml) |
| TaskManager 복제 수, 리소스와 배치 | [patches/taskmanager.yaml](../../k8s/overlays/gke/patches/taskmanager.yaml) |
| 슬롯, 병렬도와 GCS 체크포인트 경로 | [patches/flink-config.yaml](../../k8s/overlays/gke/patches/flink-config.yaml) |
| Kafka와 ClickHouse | [Kafka](../../k8s/overlays/gke/patches/kafka.yaml), [ClickHouse](../../k8s/overlays/gke/patches/clickhouse.yaml) |
| 공통 환경변수와 GKE별 값 | [base/configmap.yaml](../../k8s/base/configmap.yaml), [patches/application.yaml](../../k8s/overlays/gke/patches/application.yaml) |
| TCP 수집 사이드카 | [patches/observer.yaml](../../k8s/overlays/gke/patches/observer.yaml) |
| Alloy, kube-state-metrics, Loki, Tempo, Mimir | [agents.yaml](../../k8s/overlays/gke/monitoring/agents.yaml), [stores.yaml](../../k8s/overlays/gke/monitoring/stores.yaml) |

아래 명령은 클러스터에 접속하지 않고 합쳐진 YAML을 출력한다.

```bash
kubectl kustomize k8s/overlays/gke --load-restrictor=LoadRestrictionsNone
kubectl kustomize k8s/overlays/gke/monitoring
```

실제 릴리스에서는 `scripts/gke/render.sh`가 이미지와 버킷을 채우고 Python이 설정 체크섬, Job 이름 접두사, 브로커 교체 순서를 적용한다.
`build/gke-lab/` 아래 생성본은 직접 편집하지 않는다. 최초 배포와 교체는 [운영 절차](OPERATIONS.md)를 따른다.

## 시점별 조회

시간 선택기가 보이지 않으면 Esc로 키오스크 모드를 종료한다. 종료 시간을 과거로 지정하면 헤더에
`과거`가 표시된다. 맵은 선택 구간의 **마지막 시점에서 직전 60초** 동안 관측된 연결을 보여준다.
구간 전체의 누적 트래픽은 아니다. 파드 로그와 Flink 상세 링크도 선택한 기간을 유지한다.
종료 시간을 `now`로 되돌리면 실시간 수집 상태를 다시 검사한다.

## 파드 간 통신

![TaskManager 두 대와 JobManager 사이의 실측 RPC 점선](../../docs/fleet-flink-rpc.png)

통신 탭은 [Apache SkyWalking의 서비스 맵](https://skywalking.apache.org/docs/skywalking-horizon-ui/latest/operate/service-map/)을 참고해 전체 맵에서 시작한다. 각 육각형은 fleetsentinel 네임스페이스의 파드 한 개다. 완료된 작업은 완료 탭에 있다. 점선 테두리는 최근 60초에 수집 범위 안에서 통신이 잡히지 않은 파드다. 주황색 실선은 일반 서비스 연결, 하늘색 점선은 TaskManager에서 [JobManager RPC 포트](https://nightlies.apache.org/flink/flink-docs-release-2.0/docs/deployment/config/) 6123으로 연결한 통신이다. 제어 메시지의 종류는 구분하지 않는다.

- 기본 맵과 노드 탭에서는 Kafka 브로커 간 연결을 숨긴다. TCP 표본만으로 복제와 제어 통신을 구분할 수 없어 두 종류를 함께 처리한다. 위 표본에서 파드 10개와 연결 9개를 표시하고 브로커 간 연결 6개를 숨겼다.
- 파드를 누르면 해당 파드와 직접 통신한 상대만 보인다. Kafka를 선택하면 해당 브로커의 내부 통신도 나타난다. 전체 맵 버튼으로 돌아가거나 연결 목록에서 내부 연결을 포함한 모든 쌍을 조회할 수 있다. 확대 후 드래그로 이동하고 배율을 누르면 화면에 맞춘다.
- 선을 누르면 양쪽 파드 이름, 서버 포트, 클라이언트 기준 송수신량과 마지막 전송 시각이 나온다. 좁은 화면에는 처리량을 먼저 표시하며 RTT는 선을 눌러 확인한다.
- 화살표는 TCP 연결을 시작한 파드에서 서버로 향한다. 이동점은 최근 20초 안에 활동한 연결에서 관측 창의 전송량이 더 큰 방향을 표시한다. Kafka 소비자는 브로커에 연결한 뒤 데이터를 주로 수신한다. 선 굵기와 속도는 양방향 바이트의 초당 합계다. 동일 방향의 여러 포트는 한 선에 합산한다. 반대 방향에서 따로 연결했다면 두 선으로 표시한다.
- TCP RTT는 전송이 있었던 소켓의 커널 평활 왕복 시간(SRTT)을 표본 수로 가중 평균한 값이다. Flink INSERT 평균은 저장 TaskManager가 기록한 최근 1분의 호출 시간 합계를 호출 수로 나눈 값이다. 네트워크 왕복과 응답 대기를 구분해 읽는다.
- MQTT, Kafka 3대, 검증 프록시, ClickHouse, JobManager의 `tcp-flow` 사이드카 7개가 250ms마다 각 파드의 IPv4 TCP 소켓을 읽는다. 대상 포트는 6123, 8883, 9092, 9093, 8123, 9000이다. 측정은 수신 측 한 곳에서만 한다. 시작 직후에는 관측한 시간으로 나누고 60초 이후에는 이동 창을 사용한다. 요청 본문은 읽지 않는다.
- 노드별 Alloy가 각 사이드카의 `9417/metrics`를 5초마다 읽고 Mimir로 보낸다. Mac의 조회 터널을 종료해도 클러스터 내 RPC 수집은 계속된다. 단일 JobManager 교체 시 두 잡을 세이브포인트로 저장하고 교체 후 각각 복구해야 한다.
- 서버 UID와 상대 IP를 fleetsentinel 네임스페이스의 실행 중인 파드에 연결한다. 주소가 모호하거나 집계된 첫 전송이 파드 시작보다 이르면 해당 선을 숨긴다.
  첫 전송 시각을 내보내지 않는 이전 수집기의 표본은 파드 시작 후 60초 동안 보수적으로 숨긴다. 수집기 표본이 20초 이상 지연되거나 마지막 전송 후 60초가 지나면 다음 조회부터 선이 사라진다. 짧게 열렸다 닫힌 연결과 종료 직전의 일부 바이트는 빠질 수 있다. 선이 없다고 통신이 없었다고 단정할 수 없다.

![RPC 수집 도입 전 지연 실험 중 전체 서비스 맵](../../docs/fleet-service-topology.png)

![kafka-1 상세 화면에서 다시 보이는 브로커 간 연결](../../docs/fleet-broker-traffic.png)

위 두 그림은 2026-12-07 GKE 부하 실험 중 같은 Grafana API 표본을 패널 코드로 렌더링한 결과다. 검증 파드는 프록시와 시험 생산자를 함께 실행해 Kafka에도 연결한다. [같은 실행의 지연 구간 상세 표본](../../docs/fleet-traffic.png)에서는 저장 TaskManager → 프록시가 111.5 KiB/s, RTT 16.193ms였고 프록시 → ClickHouse가 111.5 KiB/s, RTT 2.243ms였다. Flink의 1분 평균 INSERT 시간은 106.2ms였다.

수집기 적용 후 2,400건/s 지연 실험에서 최종 키 180,110개와 경보 60건이 일치했다. 저장 역압 최대 51.8%, 적체 최대 37,297건, 경보 탐지 p95는 2,989ms였다. 아래의 기존 실험과 실행 시점 및 브로커 재시작 조건이 달라 수집기 오버헤드를 분리할 수 없다. 종료 후 저장 적체가 0으로 돌아오고 8123 포트 연결이 관측 창에서 사라졌다.

## 노드와 파드 탐색

![GKE 노드별 파드 배치와 전송량 상위 파드 쌍](../../docs/fleet-kubernetes-topology.png)

- 노드 탭 상단은 전송량이 많은 파드 쌍을 보여준다. 파드 쌍을 누르거나 파드 상세에서 통신 버튼을 누르면 관계도가 열린다.
- 워커의 CPU는 1분간 idle 시간을 제외한 비율, 메모리는 전체에서 사용 가능량을 뺀 비율이다. 헤더를 누르면 해당 노드의 파드 목록이 열린다. 노드 카드에는 짧은 이름을 사용하며 파드 선택 시 전체 이름, IP, Ready 상태와 재시작 횟수, 컨테이너 요청량이 나온다. TaskManager의 잡 이름과 Busy·역압은 Flink의 실제 파드별 시계열을 사용한다.
- 파드 탭에는 완료된 작업을 제외한 전체가 나온다. 시스템과 완료 탭으로 각각 kube-system과 Succeeded를 볼 수 있다. 이상 탭은 미준비·대기·종료 중·실패 파드를 모은다. 완료된 작업은 장애로 세지 않는다. 시스템 파드는 이름 및 상태만 수집하고 전용 Loki 링크를 제공하지 않는다.
- Grafana의 시간 범위 끝에서 조회한 kube-state-metrics 표본을 파드 UID로 결합한다. 배치 기준은 수집 대상의 exported_node다. 수집기 자체의 node와 구분한다. 표본이 오래되면 실시간 상태를 미확인으로 표시한다.

## 실측 결과

2026-12-06 서울 단일 존에서 KRaft 3대, Flink 2.0.0 세션 클러스터의 독립 잡 2개(각 병렬도 2), ClickHouse 26.3으로 측정했다. 75초 동안 Kafka에 배경 부하를 직접 발생시켰다. 각 실행에는 차량 10대의 경계 진입·이탈, 과거·중복·지연 신호가 별도로 들어간다. 각 행은 단일 실행이다.

| 배경 입력 | 조건 | ClickHouse 최종 키 | 경보 | 탐지 p95 | 최대 저장 역압 | 최대 저장 적체 |
|---:|---|---:|---:|---:|---:|---:|
| 600건/s | 첫 실행 | 45,110 | 60 | 1,899ms | 미비교 | 미비교 |
| 600건/s | 응답 지연 | 45,110 | 60 | 148ms | 미비교 | 미비교 |
| 2,400건/s | 정상 | 180,110 | 60 | 160ms | 12.1% | 0건 |
| 2,400건/s | 응답 지연 | 180,110 | 60 | 179ms | 47.5% | 8,203건 |
| 600건/s | 32초에 TaskManager 한 대 교체 | 45,110 | 60 | 586ms | 미비교 | 미비교 |

다섯 실행 모두 최종 키 집합과 차량별 경보 순서가 일치했다. 누락·추가·중복 경보는 각각 0건이다. 첫 실행은 워밍업을 분리하지 않았고, 초기 600건/s 구간에는 Mimir 평가 지연 조정이 포함돼 역압 비교에서 제외했다. 재시작 때 경보 잡에서 체크포인트 1회가 실패했고 복구 뒤 정상 완료를 확인했다. 이 실험으로 모든 장애에서 중복이 없다고 결론 내릴 수는 없다.

2,400건/s의 두 실행은 같은 검증 프록시를 거쳤다. 지연 조건은 25~50초 동안 ClickHouse 응답을 읽을 때마다 2초씩 대기한다. 저장 잡의 20초 이동 평균 INSERT 시간 최댓값이 71.89ms에서 3,242.89ms로 늘었다. 두 실행에서 경보 잡의 관측 최대 역압은 0%였다. 저장 적체는 지연 해제 후 0으로 돌아왔다. 역압은 5초마다 수집한 서브태스크 중 가장 높은 backPressuredTimeMsPerSecond를 10으로 나눈 값이다. 적체는 소스의 음수가 아닌 pendingRecords 합계다.

![저장 응답 지연 중 Grafana API의 실측값으로 렌더링한 Business Charts 패널](../../docs/fleet-service-map-delay.png)

그림은 개편 전 서비스 맵에서 지연 구간 중 한 시점을 렌더링한 결과다. 아래의 최근 검증 수치는 직전 완료된 실행에 해당한다. 테스트와 별도로 Mac에서 SQLite와 차량용 mTLS 인증서를 사용해 보낸 120건은 브리지 ACK 후 대기 0건, fleet.signals 뷰에서 seq 0~119 일치까지 확인했다. 실제 Raspberry Pi는 연결하지 않았다.

## 배치와 비용 관리

- 워커는 asia-northeast3-a의 e2-highmem-2 4대다. 노드당 할당 가능량은 1,930m CPU와 약 13GiB다. 세 브로커는 서로 다른 노드에 배치하고, 두 TaskManager에도 같은 제약을 적용한다. 토픽 3개와 파티션 7개는 RF 3, 정상 ISR 3, 최소 ISR 2다.
- PD Balanced 총 240GiB 중 부팅 120, Kafka 45, ClickHouse 50, EMQX 5, Mimir 10, Loki 6, Tempo 4GiB다. 기존 계획에서 빠진 EMQX의 1GiB 기본 볼륨은 실제 초기화 중 공간이 부족했다. 합계는 서울 할당량 250GiB 이내다.
- 배포 계획의 단가 기준 워커 4대, 디스크, 외부 IPv4의 시간당 추정치는 약 $0.53이다. GKE 관리비 무료 크레딧이 남았다는 전제이며 GCS, 이미지, 로그와 송신료는 별도다. 브라우저나 Grafana를 닫아도 클라우드는 계속 실행된다.
- 전송과 부하를 먼저 멈추고 적체 0을 확인한다. 저장 및 경보 잡의 세이브포인트를 만들고 두 잡을 취소한 뒤 노드 풀을 0대로 줄이는 명령은 `scripts/gke/session.sh pause`다. 세이브포인트만 만들려면 `scripts/gke/session.sh save`를 쓴다. 재개는 `scripts/gke/session.sh restore`다. GCS 경로는 로컬 `build/gke-lab/savepoints.json`에 남는다. 재개는 두 잡이 없을 때만 제출한다. 서비스 사용 중에는 pause를 실행하지 않는다.
- 노드가 0대여도 데이터 디스크 120GiB와 버킷, 이미지, 클러스터는 남는다. 중지 중에도 보관 비용이 들며 Kafka 보존 기간은 24시간이다. 체험 잔액과 종료일은 콘솔에서 확인한다. 스크립트는 결제 계정 연결, 유료 업그레이드, 한도 증설을 수행하지 않는다.

## 실행

저장소 루트에서 Bash로 실행한다. gcloud와 GKE 인증 플러그인, kubectl, Docker Desktop과 buildx, JDK, Python 3과 PyYAML, Node.js, OpenSSL이 필요하다. 차량 검증은 exploration의 기존 Python 가상환경을 쓴다.

초기 대상은 Git에서 제외한 `build/gke-lab/trial-target` 한 줄에 공백으로 구분한 `PROJECT_ID ACCOUNT_EMAIL BILLING_ACCOUNT_ID YYYYMMDD`로 고정한다. 마지막 필드는 체험 만료 전 배포를 막기 시작할 UTC 날짜다. 기존 환경은 이미 설정돼 있다. 계정과 프로젝트, 연결된 결제 계정, 날짜 검사는 체험 잔액 또는 요금제 변경 여부를 보장하지 않는다. 클러스터 생성과 재개 전 무료 체험 상태를 확인한다.

```bash
# 신규 구축
scripts/gke/prepare.sh
scripts/gke/build.sh
scripts/gke/cluster.sh
scripts/gke/deploy.sh
scripts/gke/monitor.sh

# 별도 터미널에서 계속 실행
scripts/gke/tunnels.sh

# Mac에서 Grafana 생성 또는 재시작
scripts/gke/grafana.sh
scripts/gke/probe.sh
scripts/gke/validate.sh steady delay
RATE=2400 scripts/gke/validate.sh steady delay
scripts/gke/validate.sh restart
scripts/gke/verify-map.sh
scripts/gke/check-local.sh build/gke-lab/map-frames.json
```

`restart`는 전용 실험 클러스터에서 TaskManager Pod 한 개를 실제로 교체한다. 실행별 JSON은 `build/gke-lab/`에 저장한다. 각 실행 종료 후 20초 정도 기다렸다가 `python3 scripts/gke/measure.py build/gke-lab/steady-*.json build/gke-lab/delay-*.json`으로 해당 시간대 Mimir 표본을 대조한다. 생성기 최대 지각이 100ms를 넘으면 해당 실행은 실패로 기록한다. 운영 데이터에는 지연 프록시를 사용하지 않는다.

## 코드 구성

- `lab.json`에서 리전과 로컬 포워딩 포트를 관리한다. 포트를 바꾼 뒤 터널과 Grafana를 다시 시작한다.
- `infra/observability/service-map/dashboard.py`가 SVG 자산, PromQL과 화면 코드를 하나의 패널로 묶는다. 배포 그림을 수정해도 대시보드 생성에 영향을 주지 않는다.
- `src/metrics.js`에서 프레임과 시각을 해석하고 `inventory.js`에서 파드 상태를 계산한다.
  `graph.js`가 송수신 파드를 연결한다. `layout.js`의 위치 계산은 연결을 생성하지 않는다.
- `scripts/gke/check-local.sh`는 클라우드 연결 없이 매니페스트와 패널을 검증한다.
  실제 수집 자료로 확인할 때는 `verify-map.sh`를 실행한 뒤 생성된 프레임 경로를 인자로 전달한다.
- `grafana.sh`는 컨테이너 실행 설정이 바뀌면 기존 컨테이너를 중지하고 이름을 바꿔 보관한다.
  새 컨테이너에는 파일로 관리하는 대시보드와 데이터 소스가 설치된다.

## 관측 범위

- 노드와 파드의 배치는 kube-state-metrics에서 가져온다. 아이콘은 서비스 맵의 독립 SVG 파일에서 읽는다. 현재 대상은 fleetsentinel, observability, kube-system이다. kube-state-metrics만 노드 목록과 시스템 파드 메타데이터를 조회할 수 있다. 별도 장비인 Raspberry Pi는 GKE 파드 목록에 포함되지 않는다.
- Alloy는 노드별 한 개다. Mimir는 5초 수집과 Flink 집계 규칙, Loki는 두 네임스페이스의 컨테이너 로그, Tempo는 브리지에서 Kafka 전송 완료까지 10% 표본을 수집한다. 경로 전체를 자동 추론한 분산 트레이싱은 제공하지 않는다. Mimir 보존은 72시간, Loki와 Tempo는 48시간이다.
- Grafana는 Mac의 127.0.0.1:13000에서 Viewer로만 접근한다. 터널은 Mimir 19009, Loki 13100, Tempo 13200, Flink 18081, MQTT 18883을 루프백에 연결한다. 차량 서버 주소와 허용 IP가 정해지기 전까지 외부 진입점은 만들지 않는다. Pi가 Mac에 SSH로 접속할 수 있다면 로컬 포워딩으로 127.0.0.1:18883을 터널링할 수 있다.
- PKI는 실험용이며 단말 인증서 유효기간은 7일이다. 갱신할 때 기존 인증서를 덮어쓰지 말고 새 디렉터리에 발급 후 서버와 브리지 Secret, 단말 인증서를 함께 교체한다. CA 개인키와 kubeconfig, 시험 결과는 Git에 올리지 않는다.
- 대시보드와 데이터 소스는 파일에서 재생성한다. 서비스 맵의 소스는 `infra/observability/service-map/`, GKE 전용 구성은 `k8s/overlays/gke/`에 있다. 명령은 kubectl 기본 컨텍스트와 분리한 전용 kubeconfig를 사용한다.
