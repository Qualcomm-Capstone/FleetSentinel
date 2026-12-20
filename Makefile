# FleetSentinel — 로컬 인프라 오케스트레이션
# 인프라 검증: make up → make topics → make smoke
#
# 신호·객체 메타데이터 경로는 차량(WAL) → gRPC 게이트웨이 → Kafka 까지 이어져 있다:
#   make up → make topics → make certs → make gateway → make ship
# MQTT 회귀 검증: make mqtt-test → make mqtt-integration-test
# 설계 = docs/sdd.md
ENV_RUN = node scripts/with-local-env.mjs
COMPOSE := docker compose -f infra/docker-compose.yml
COMPOSE_ENV_FILES := $(if $(FLEET_ENV_FILE),$(abspath $(FLEET_ENV_FILE)),$(if $(wildcard .env),$(abspath .env),/dev/null))
export COMPOSE COMPOSE_ENV_FILES FLEET_ENV_FILE

.DEFAULT_GOAL := help
.PHONY: mqtt-test mqtt-integration-test
mqtt-test: ## MQTT 수집 정책·보존·명령·저장 확인 단위 테스트
	cd exploration && PYTHONPATH=. .venv/bin/python -m pytest -q tests/test_mqtt_binary.py tests/test_mqtt_collection.py tests/test_mqtt_edge_runtime.py tests/test_fleet_replay.py tests/test_nuscenes_stream.py tests/test_transmission.py tests/test_sqlite_storage.py tests/test_clip_mqtt.py tests/test_clip_commands.py tests/test_clip_upload.py tests/test_clip_crash_boundaries.py tests/test_clip_runtime.py tests/test_clip_https.py tests/test_raw_lifecycle.py

mqtt-integration-test: ingestion-build ## 격리된 MQTT/Kafka 컨테이너로 mTLS·ACL·재전송·저장 확인 검증
	cd exploration && RUN_MQTT_INTEGRATION=1 PYTHONPATH=. .venv/bin/python -m pytest -q tests/test_mqtt_integration.py tests/test_fleet_replay_integration.py tests/test_clip_mqtt_integration.py

NUSCENES_ARGS ?= --scene scene-0535 --state-dir data/nuscenes-edge
.PHONY: nuscenes-record nuscenes-replay nuscenes-pipeline-test
nuscenes-record: ## nuScenes 개별 센서 이벤트 → 차량 영속 저장 (클라우드 미연결)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/replay_nuscenes.py --offline $(NUSCENES_ARGS)

nuscenes-replay: ## nuScenes 개별 이벤트 → 영속화 → 정책별 MQTT/HTTPS 전송 (인증서 인자 필요)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/replay_nuscenes.py $(NUSCENES_ARGS)

nuscenes-pipeline-test: flink-build ## 실제 scene-0535 → 10초 배치/관제 전환 → Docker 서버 저장값 전수 대조 (Flink 8081 필요)
	bash scripts/build-validation-minio.sh
	$(GRADLE) :service-clip-upload:bootJar
	RUN_NUSCENES_PIPELINE=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_nuscenes_pipeline_live.py

FLEET_ARGS ?=
WEBOTS_ARGS ?=
WEBOTS_STATE ?= data/webots-edge
NODE ?= node
.PHONY: webots-demo webots-ingest webots-test webots-live-test webots-native-test
webots-demo: ## Webots 6카메라·32채널 LiDAR·5Radar 생성 (기본 시뮬레이션 시간, MQTT 없음)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/webots_ingest.py --state-dir $(WEBOTS_STATE) --profile nuscenes --record-only $(WEBOTS_ARGS)

webots-ingest: ## Webots 센서를 기존 mTLS MQTT 경로로 전송 (--pki 필요)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/webots_ingest.py --state-dir $(WEBOTS_STATE) --profile nuscenes $(WEBOTS_ARGS)

webots-test: ## Webots 센서 인코딩·좌표·시나리오 단위 검증
	PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q exploration/tests/test_webots_source.py exploration/tests/test_webots_export.py exploration/tests/test_live_media.py

WEBOTS_EXPORT_ARGS ?= --state-dir data/webots-edge --out data/webots-nuscenes
.PHONY: webots-export webots-export-live-test
webots-export: ## Webots MCAP → nuScenes devkit 카메라/LiDAR 부분집합 (없는 값 합성 안 함)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/export_webots_nuscenes.py $(WEBOTS_EXPORT_ARGS)

webots-export-live-test: ## 실제 Webots → devkit → 기존 MCAP 변환/Rerun 전체 검증
	RUN_WEBOTS_EXPORT_INTEGRATION=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_webots_export_live.py

.PHONY: webots-pipeline-test webots-pipeline-up webots-pipeline-down
webots-pipeline-up: ## 검증용 최소 Flink 클러스터 시작 (8081 사용)
	COMPOSE_DISABLE_ENV_FILE=1 docker compose --env-file /dev/null -f infra/webots-validation-compose.yml up -d --wait

webots-pipeline-down: ## 검증용 Flink 클러스터와 임시 체크포인트 정리
	COMPOSE_DISABLE_ENV_FILE=1 docker compose --env-file /dev/null -f infra/webots-validation-compose.yml down -v

webots-pipeline-test: flink-test flink-build ## 실제 Webots 기록 → mTLS MQTT → Kafka → Flink → ClickHouse 검증
	PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q exploration/tests/test_pipeline_cleanup.py exploration/tests/test_pipeline_values.py
	RUN_WEBOTS_PIPELINE_INTEGRATION=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_webots_pipeline_live.py

.PHONY: webots-raw-pipeline-test
webots-raw-pipeline-test: flink-test flink-build ## 실제 Webots 신호 + 원본 MCAP HTTPS 업로드·참조 종단 검증
	bash scripts/build-validation-minio.sh
	$(GRADLE) :service-clip-upload:bootJar
	PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q exploration/tests/test_clip_upload.py exploration/tests/test_pipeline_cleanup.py exploration/tests/test_pipeline_values.py
	RUN_WEBOTS_PIPELINE_INTEGRATION=1 RUN_WEBOTS_RAW_UPLOAD=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_webots_pipeline_live.py

WEBOTS_LOAD_VEHICLES ?= 4
WEBOTS_LOAD_CLONE_SPOOL ?= 0
WEBOTS_LOAD_WORKER_POLL_MS ?= 500
WEBOTS_LOAD_TLS_MEMORY_MIB ?= 64
.PHONY: webots-fleet-load-test
webots-fleet-load-test: flink-test flink-build ## 동시 차량 신호 + 원본 업로드 부하·지연·무결성 측정 (2~64대)
	bash scripts/build-validation-minio.sh
	$(GRADLE) :service-clip-upload:bootJar
	RUN_WEBOTS_PIPELINE_INTEGRATION=1 WEBOTS_LOAD_VEHICLES=$(WEBOTS_LOAD_VEHICLES) WEBOTS_LOAD_CLONE_SPOOL=$(WEBOTS_LOAD_CLONE_SPOOL) WEBOTS_LOAD_WORKER_POLL_MS=$(WEBOTS_LOAD_WORKER_POLL_MS) WEBOTS_LOAD_TLS_MEMORY_MIB=$(WEBOTS_LOAD_TLS_MEMORY_MIB) PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_webots_pipeline_live.py

webots-live-test: ## 실제 Webots → 격리 MQTT/Kafka/ACK + MCAP 독립 재생 검증
	RUN_WEBOTS_INTEGRATION=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_webots_live.py

webots-native-test: ## Docker 없이 실제 12센서 출력·시간 간격·MCAP 재생 검증
	RUN_WEBOTS_NATIVE=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q -s exploration/tests/test_webots_live.py -k without_docker

# Webots is the supported local simulator.
.PHONY: simulator-demo simulator-ingest simulator-test simulator-viewer simulator-live
simulator-demo: webots-demo ## 기본 Webots nuScenes 센서 구성으로 실제 데이터 생성
simulator-ingest: webots-ingest ## 기본 Webots 신호를 MQTT로 수집
simulator-test: webots-test webots-native-test ## Webots 단위 검증 및 실제 12센서/MCAP 검증
simulator-viewer: ## 완료한 Webots MCAP를 브라우저 재생용으로 준비
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/prepare_webots_viewer.py --state-dir $(WEBOTS_STATE)
.PHONY: signaling-build live-routing-test
signaling-build: ## Spring WebRTC 시그널링 서버 빌드
	$(GRADLE) :service-signaling:bootJar

live-routing-test: signaling-build ## 합성 영상으로 P2P, TURN 및 MediaMTX 전환 검증
	cd exploration && RUN_LIVE_ROUTING=1 PYTHONPATH=. .venv/bin/python -m pytest -q --tb=short tests/test_live_routing.py

simulator-live: ingestion-build signaling-build ## Webots 카메라 → WebRTC 라이브·원본 저장 데모 (Node 22.12+)
	$(GRADLE) :service-clip-upload:bootJar
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/live_demo.py --node $(NODE)

.PHONY: fleet-plan fleet-replay
fleet-plan: ## nuScenes 다중 차량 장면·시점 배정 확인 (연결/DB 생성 없음)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/replay_fleet.py --policy exploration/fleet-policy.example.json $(FLEET_ARGS) --dry-run

fleet-replay: ## 기존 MQTT 브로커/bridge로 소규모 차량 재생 (차량별 인증서 필요)
	PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/replay_fleet.py --policy exploration/fleet-policy.example.json --pki ./mqtt-pki $(FLEET_ARGS)

.PHONY: help up down restart ps logs topics smoke clean pull config ha-demo \
        certs gateway gateway-test ship ship-impersonate verify-kafka \
        mcap ch-schema ch-backfill-operations flink-build flink-submit flink-test k8s-render \
        api api-build dashboard

help: ## 명령 목록
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n",$$1,$$2}'

config: ## compose 문법 검증
	@$(COMPOSE) config -q && echo "compose config OK"

pull: ## 이미지 사전 당기기
	$(COMPOSE) pull

up: ## 스택 기동 (헬시까지 대기)
	@$(COMPOSE) up -d --wait; rc=$$?; $(COMPOSE) ps; exit $$rc

down: ## 스택 종료 (볼륨 유지)
	$(COMPOSE) --profile sql --profile mqtt down

clean: ## 스택 종료 + 볼륨/데이터 삭제
	$(COMPOSE) --profile sql --profile mqtt down -v

restart: down up ## 재기동

ps: ## 상태
	$(COMPOSE) ps

logs: ## 로그 팔로우 (make logs S=kafka1)
	$(COMPOSE) logs -f $(S)

topics: ## Kafka 토픽 부트스트랩 (RF=3 / min.insync.replicas=2)
	$(ENV_RUN) -- bash scripts/create-topics.sh

smoke: ## 인프라 수용 스모크 테스트 (전 서비스 healthy + 토픽 + ClickHouse + MinIO)
	$(ENV_RUN) -- bash scripts/smoke.sh

ha-demo: ## Kafka HA broker-kill 데모 (ADR-009, 별도 토픽 사용)
	bash scripts/ha-demo.sh

# ── 수집 게이트웨이 ────────────────────────────────────────────────────────
# 개발용 사설 PKI다. 공개 CA는 vehicle-0042 같은 이름을 발급해주지 않는다(SDD S-9).
# 제조 프로비저닝·로테이션·폐기는 스코프 밖 — SDD L-7.
PKI ?= ./pki
MQTT_PKI ?= ./mqtt-pki
JAVA21 ?= $(shell /usr/libexec/java_home -v 21 2>/dev/null)
JAVA21_BIN = $(if $(JAVA21),$(JAVA21)/bin/java,java)
GRADLE := ./backend/gradlew -p backend --console=plain

certs: ## 개발용 사설 CA + 차량 인증서 발급 (pki/)
	PKI_DIR=$(PKI) bash scripts/gen-certs.sh vehicle-0001 vehicle-0002

.PHONY: ingestion-build ingestion
ingestion-build: ## Spring 텔레메트리 수집 서버 빌드
	$(GRADLE) :service-telemetry-ingestion:bootJar

ingestion: ingestion-build ## MQTT_PKI와 KAFKA_BOOTSTRAP으로 수집 서버 실행
	"$(JAVA21_BIN)" -jar backend/service-telemetry-ingestion/build/libs/service-telemetry-ingestion-0.1.0.jar

gateway-test: ## 게이트웨이 테스트 — 단위 + 통합 (임베디드 Kafka로 mTLS·사칭 차단까지)
	$(GRADLE) :service-clip-upload:check

gateway: ## 게이트웨이 기동 (MQTT 클립 제어 · gRPC 9090 · 관리 HTTP 8082)
	$(GRADLE) :service-clip-upload:bootJar
	$(ENV_RUN) "FLEETSENTINEL_PKI=$(PKI)" "MQTT_PKI=$(MQTT_PKI)" \
	  SPRING_PROFILES_ACTIVE=local -- "$(JAVA21_BIN)" -jar backend/service-clip-upload/build/libs/service-clip-upload-0.1.0.jar

.PHONY: mqtt-broker
mqtt-broker: ## 개발용 mTLS 인증서로 로컬 EMQX 기동
	$(ENV_RUN) "MQTT_PKI=$(MQTT_PKI)" -- bash -ec ' \
	  if [ ! -e "$$MQTT_PKI" ]; then bash scripts/gen-mqtt-certs.sh "$$MQTT_PKI" vehicle-0001 vehicle-0002; fi; \
	  export MQTT_BROKER_PKI="$${MQTT_BROKER_PKI:-$$PWD/mqtt-local/broker-pki}"; \
	  [[ "$$MQTT_BROKER_PKI" = /* ]] || MQTT_BROKER_PKI="$$PWD/$$MQTT_BROKER_PKI"; \
	  bash scripts/prepare-mqtt-broker-pki.sh "$$MQTT_PKI" "$$MQTT_BROKER_PKI"; \
	  $(COMPOSE) --profile mqtt up -d --wait mqtt'

ship: ## nuScenes 신호·객체 메타데이터 → WAL → 게이트웨이 → Kafka 종단 재생
	cd exploration && PYTHONPATH=. .venv/bin/python scripts/ship_to_gateway.py \
	  --dataroot ../data/nuscenes --pki ../$(PKI) --vehicle vehicle-0001 --scenes 2

mcap: ## nuScenes 장면 → MCAP 클립 변환 (중량 경로 입력)
	cd exploration && PYTHONPATH=. .venv/bin/python scripts/convert_scenes.py \
	  --dataroot ../data/nuscenes --out ../data/mcap --scenes 3

# ── Flink 파이프라인 ───────────────────────────────────────────────────────
FLINK_JAR := flink-pipeline/build/libs/flink-pipeline-0.1.0.jar
ch-schema: ## ClickHouse 스키마·운행 지표 MV·TTL 적용
	$(COMPOSE) exec -T clickhouse sh -ec 'exec clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --multiquery' \
	  < infra/clickhouse/001-schema.sql
	@echo "적용 완료 — 애플리케이션은 _raw 가 아니라 뷰를 본다(L-14)"

ch-backfill-operations: ## 기존 fleet_status를 운행 통계에 반영 (재실행 가능)
	$(COMPOSE) exec -T clickhouse sh -ec 'exec clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --multiquery' \
	  < infra/clickhouse/backfill-operational-status.sql

flink-test: ## Flink 잡 테스트 (Python 이식 대조 포함)
	./flink-pipeline/gradlew -p flink-pipeline test

flink-build: ## 잡 JAR 빌드
	./flink-pipeline/gradlew -p flink-pipeline shadowJar
	@ls -la $(FLINK_JAR)

.PHONY: flink-studio flink-studio-ddl
flink-studio: flink-build ## 로컬 Flink SQL Gateway와 Str:::lab Studio 실행
	$(COMPOSE) --profile sql up -d --wait kafka1 kafka2 kafka3 clickhouse taskmanager flink-studio
	@echo 'http://localhost:3030  |  make flink-studio-ddl JOB=storage 또는 JOB=alerts'
	@echo '최초 실행 시 make topics ch-schema로 토픽과 테이블을 준비하세요. 기존 잡과 동시에 실행하면 출력이 중복됩니다.'

JOB ?= storage
flink-studio-ddl: ## 새 Studio 세션에 붙여넣을 테이블 등록 SQL 출력
	@$(COMPOSE) --profile sql exec -T flink-sql-gateway java \
	  -cp '/opt/flink/lib/*:/jars/fleetsentinel.jar' io.fleetsentinel.pipeline.SqlPipeline \
	  --job "$(JOB)" $(FLINK_COMMON_ARGS) $(FLINK_ALERT_ARGS) $(FLINK_STORAGE_ARGS)

FLINK_COMMON_ARGS = $(if $(CHECKPOINT_MS),--checkpoint-ms "$(CHECKPOINT_MS)")
FLINK_ALERT_ARGS = $(if $(ODD_BOUNDS),--odd-bounds "$(ODD_BOUNDS)") \
	$(if $(STOP_AFTER_MS),--stop-after-ms "$(STOP_AFTER_MS)") \
	$(if $(MONITOR_STALE_MS),--monitor-stale-ms "$(MONITOR_STALE_MS)")
FLINK_STORAGE_ARGS = $(if $(BATCH_SIZE),--batch-size "$(BATCH_SIZE)")

flink-submit: flink-build ## 알림·ClickHouse 적재를 독립 Flink 잡으로 제출
	$(COMPOSE) cp $(FLINK_JAR) jobmanager:/tmp/job.jar
	$(COMPOSE) exec -T jobmanager flink run -d \
	  -c io.fleetsentinel.pipeline.AlertPipeline /tmp/job.jar \
	  $(FLINK_COMMON_ARGS) $(FLINK_ALERT_ARGS) $(if $(ALERT_GROUP),--group "$(ALERT_GROUP)")
	$(COMPOSE) exec -T jobmanager flink run -d \
	  -c io.fleetsentinel.pipeline.StoragePipeline /tmp/job.jar \
	  $(FLINK_COMMON_ARGS) $(FLINK_STORAGE_ARGS) $(if $(STORAGE_GROUP),--group "$(STORAGE_GROUP)")

# ── 관제 API ───────────────────────────────────────────────────────────────
api-build: ## API JAR 빌드
	$(GRADLE) :service-api:bootJar
	@ls -la backend/service-api/build/libs/service-api-0.1.0.jar

api: api-build ## API 기동 (:8080) — ClickHouse 질의 + telemetry/alert SSE
	$(ENV_RUN) -- "$(JAVA21_BIN)" -jar backend/service-api/build/libs/service-api-0.1.0.jar

dashboard: ## 대시보드를 **실 API** 로 띄운다 (VITE_API 없으면 목업)
	$(ENV_RUN) VITE_API=http://localhost:8080 -- npm --prefix frontend run dev

k8s-render: ## k8s 매니페스트 렌더 (적용은 하지 않는다)
	@kubectl kustomize k8s/overlays/local | grep -c '^kind:' | \
	  xargs -I{} echo "{}개 리소스 렌더 OK — 실제 클러스터 검증은 안 했다(문법까지다)"

verify-kafka: ## Kafka 적재분을 꺼내 레코드 디코딩 + 결번·채널 대조 (BOOT=<boot_id>)
	@# "보냈다"가 아니라 "저장 계층이 실제로 받았다"를 확인한다.
	@test -n "$(BOOT)" || { echo "BOOT=<boot_id> 가 필요하다 — make ship 출력에 찍힌다"; exit 1; }
	cd exploration && PYTHONPATH=. .venv/bin/python scripts/verify_kafka.py \
	  --boot-id $(BOOT) --vehicle vehicle-0001

ship-impersonate: ## 사칭 시도 — PERMISSION_DENIED로 끊겨야 정상 (SDD S-9)
	@# 거절이 곧 성공이다. 재생기는 끊기면 1을 돌려주므로 여기서 뒤집는다 —
	@# 통과해버리면 그때가 실패다.
	@cd exploration && PYTHONPATH=. .venv/bin/python scripts/ship_to_gateway.py \
	  --dataroot ../data/nuscenes --pki ../$(PKI) \
	  --vehicle vehicle-0001 --claim vehicle-0002 --scenes 1 2>&1 \
	  | tee /dev/stderr | grep -q "PERMISSION_DENIED" \
	  && echo "✅ 사칭이 차단됐다" \
	  || { echo "❌ 사칭이 통과했다 — 신원 바인딩이 깨졌다"; exit 1; }
.PHONY: live-camera-test live-camera-unit
live-camera-unit: ## 라이브 세션·키프레임·원본 업로드 우선순위 검증
	PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q exploration/tests/test_live_sessions.py exploration/tests/test_live_control.py exploration/tests/test_live_media.py exploration/tests/test_live_codec.py exploration/tests/test_live_rate.py exploration/tests/test_live_priority.py exploration/tests/test_raw_exports.py exploration/tests/test_incident_budget.py exploration/tests/test_live_recording_recovery.py

live-camera-test: ## 실제 nuScenes → MQTT → WebRTC → 독립 Chrome 두 개 재생 검증
	RUN_LIVE_MEDIA=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py

.PHONY: live-camera-archive-test
live-camera-archive-test: ## 라이브 구간 저장 → HTTPS 원본·서버 체크섬·Kafka 참조까지 검증
	$(GRADLE) :service-clip-upload:bootJar
	RUN_LIVE_MEDIA=1 RUN_LIVE_ARCHIVE=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py -k reaches_object

.PHONY: live-camera-network-test live-camera-soak-test
live-camera-network-test: ## 격리된 회선 제한·미디어 단절·30초 요청 만료 검증
	docker build -t fleet-live-network-test - < infra/live-network-test.Dockerfile
	RUN_LIVE_MEDIA=1 RUN_LIVE_BANDWIDTH=1 RUN_LIVE_OUTAGE=1 RUN_LIVE_TIMEOUT=1 RUN_LIVE_REVOKE=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py -k 'limited_vehicle_uplink or media_outage or offline_start or server_revokes'

live-camera-soak-test: ## 합성 카메라 두 개로 실제 5분 연속 시청 검증
	RUN_LIVE_MEDIA=1 RUN_LIVE_SOAK=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py -k five_minutes

.PHONY: live-camera-retry-test
live-camera-retry-test: ## 구간 추출 실패 후 관제 화면에서 보호된 원본 재시도 검증
	RUN_LIVE_MEDIA=1 RUN_LIVE_RETRY=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py -k failed_export_retries

.PHONY: live-camera-capacity-test
live-camera-capacity-test: ## 사건 공간 부족·평시 녹화 유지·수동 재요청의 서버 저장 검증
	$(GRADLE) :service-clip-upload:bootJar
	RUN_LIVE_MEDIA=1 RUN_LIVE_CAPACITY=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py -k incident_capacity

.PHONY: live-camera-review-test
live-camera-review-test: ## 리뷰 회귀: 실제 재생 재개·역순 카메라 요청·서버 저장·용량 거절
	$(GRADLE) :service-clip-upload:bootJar
	RUN_LIVE_MEDIA=1 RUN_LIVE_REVIEW=1 RUN_LIVE_ARCHIVE=1 RUN_LIVE_CAPACITY=1 PYTHONPATH=exploration exploration/.venv/bin/python -m pytest -q --tb=short exploration/tests/test_live_media_integration.py -k 'review_fixes or reaches_object or incident_capacity'
