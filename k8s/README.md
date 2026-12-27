# 로컬 Kubernetes 배포

`clips-local`은 개발 PC에서 차량 시뮬레이터의 MQTT 수집과 원본 클립 업로드를 시험하는 kind 구성이다. 신호는 EMQX와 수집 서버를 거쳐 Kafka로 들어가고, 차량은 API가 발급한 서명 URL로 원본을 MinIO에 올린다.

| Spring Boot 애플리케이션 | Deployment | 클러스터 내부 주소 |
|---|---|---|
| `service-api` | `gateway`, `gateway-secondary` | `gateway:8080` HTTP, `gateway:8082` 관리 |
| `service-telemetry-ingestion` | `mqtt-bridge` | Pod의 9101 포트에서 `/ready`, `/metrics` |

API 두 인스턴스는 같은 이미지와 PostgreSQL 작업 큐를 사용한다. API와 수집 서버는 `fleet-config`의 `MQTT_URI`에서 브로커 주소를 읽는다. API의 MQTT 인증서 CN은 각각 `clip-service`, `clip-service-2`다. 수집 서버는 `bridge` 인증서로 접속한다.

`clips-local`은 ClickHouse와 Flink를 배포하지 않으므로 이 구성에서는 통계 조회를 시험할 수 없고 Kafka 알림 구독을 끈다. 실시간 영상 관제와 시그널링도 기본적으로 꺼져 있다. Flink와 ClickHouse 검증에는 별도의 [모니터링 클러스터](overlays/flink-monitoring/README.md)를 사용한다.

## 시작

Docker, kind, kubectl, Java 21, OpenSSL을 준비하고 저장소 루트에서 실행한다.

```sh
bash scripts/k8s-local.sh
kubectl --kubeconfig mqtt-local/k8s/kubeconfig --context kind-fleetsentinel \
  -n fleetsentinel get pods,svc,pvc
```

스크립트가 전용 클러스터 `fleetsentinel`을 만들고 개발 인증서와 서비스를 설치한다. 다시 실행하면 기존 인증서와 볼륨을 사용하고 브로커·API·수집 서버·TLS 프록시를 재시작한다.

## 차량 연결

| 용도 | 개발 PC에서 접속할 주소 | 인증 |
|---|---|---|
| 신호 전송·클립 요청 | `localhost:30883` | MQTT mTLS, 차량별 인증서 |
| 원본 업로드 | `https://localhost:30443` | 서버 인증서와 서명 URL |

`mqtt-local/k8s/`는 개발 PC의 클러스터 상태 디렉토리다. `kubeconfig`는 클러스터 접속에, `mqtt-pki/`는 브로커와 차량 인증에 쓴다. MQTT 클라이언트마다 고유한 인증서 CN이 필요하다. 이 구성의 MQTT 인증서 유효기간은 7일이다.

기본 포트는 개발 PC의 루프백에 바인딩된다. 실제 차량에서 연결하려면 차량이 접근할 주소로 포트를 공개하고, 서버 인증서의 SAN과 `OBJECT_STORE_PRESIGN_ENDPOINT`를 해당 주소에 맞춘다. [포트 설정](kind.yaml) · [배포 설정](overlays/clips-local/kustomization.yaml)

## 클러스터 삭제

다음 명령은 전용 클러스터와 그 안의 볼륨 데이터를 삭제한다.

```sh
kind delete cluster --name fleetsentinel --kubeconfig mqtt-local/k8s/kubeconfig
```
