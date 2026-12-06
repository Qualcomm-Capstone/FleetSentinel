# GKE 배포와 복구

저장소 루트에서 실행한다. 전용 대상은 Git에 포함하지 않는 `build/gke-lab/trial-target`의 한 줄에
`PROJECT_ID ACCOUNT_EMAIL BILLING_ACCOUNT_ID YYYYMMDD` 순서로 둔다. 날짜는 UTC 기준 사용 중단일이다.
스크립트가 계정과 프로젝트, 결제 계정, 날짜를 확인한다. 잔여 크레딧과 무료 체험 상태는 콘솔에서 확인한다.
배포 스크립트에는 결제 계정 연결이나 유료 전환 단계가 없다.

## 최초 배포

`prepare.sh`와 `cluster.sh`는 클라우드 리소스를 생성할 수 있다. 이미 실행 중인 클러스터의 애플리케이션을
교체할 때는 아래의 업그레이드 절차를 따른다. 기본 이미지 태그는 현재 Git 커밋의 짧은 SHA다.
같은 소스에서 빌드와 배포를 진행하고 별도 버전이 필요하면 모두 같은 `TAG`를 지정한다.

```bash
scripts/gke/prepare.sh
scripts/gke/build.sh
scripts/gke/cluster.sh
scripts/gke/deploy.sh
scripts/gke/monitor.sh
scripts/gke/session.sh verify
```

## 기존 배포 교체

1. 차량 전송과 부하 생성을 멈추고 Kafka 적체가 해소됐는지 확인한다.
2. `scripts/gke/build.sh`로 이미지를 준비하고 `scripts/gke/upgrade.sh`를 실행한다.
3. 스크립트가 이미지, 인증서, 서버 dry-run과 체크포인트를 확인한다. 두 잡의 세이브포인트를 모두 확보한 후 잡을 중단한다.
4. 브로커를 한 대씩 교체하고 ISR 복구를 확인한다. 초기화 Job은 실행마다 새 이름을 쓴다. 토픽 생성과 스키마 적용은 기존 데이터를 지우지 않는다. 기존 토픽 파티션 변경과 테이블 변경에는 별도 마이그레이션이 필요하다.
5. TaskManager 두 대와 빈 슬롯 네 개가 등록되면 잡을 복구한다. 복구 경로, 잡 이름, RUNNING 상태와 최근 GCS 체크포인트 두 개를 확인한 뒤 설치된 제출 매니페스트를 보관한다.

`scripts/gke/rollout-flow.sh`는 최초 배포나 업그레이드를 성공한 뒤에만 사용한다.
기존 앱 이미지를 유지한 채 수집기 설정과 사이드카만 교체한다. JobManager도 교체되므로 같은 중단 구간이 필요하다.
`monitor.sh`는 별도로 실행한다. NetworkPolicy는 GKE의 정책 적용 기능이 활성화되어야 트래픽을 차단한다.

## 중단된 배포

`build/gke-lab/savepoints.json`과 `installed-submit.yaml`을 보존한다. 노드 풀을 유지한 채
`session.sh save`로 저장하거나 `session.sh stop`으로 저장 후 중단한다.
배포 실패 시 파드와 활성 잡, 적용된 이미지 및 설정을 확인한다. 일부 잡이 살아 있으면 자동으로 중복 제출하지 않는다.
두 잡이 모두 중단되고 의존성이 정상일 때만 다음 중 해당하는 명령을 실행한다.

- 새 버전으로 복구할 때는 해당 버전의 `render.sh`를 실행한 뒤 `session.sh restore-only`를 사용한다.
- 마지막으로 검증된 버전의 제출 매니페스트를 쓸 때는 `session.sh restore-installed`를 사용한다. 이미 적용한 앱 설정은 자동으로 되돌아가지 않는다.
- 노드 풀까지 중지할 때는 `session.sh pause`를 사용한다. `session.sh restore`는 노드 풀을 재개한다.

## MQTT 인증서

`scripts/gke/rotate-certs.sh check`는 서버와 브리지의 공개 인증서를 클러스터와 대조하고
로컬 인증서 및 키의 일치 여부를 확인한다. 유효기간이 24시간 미만이면 실패한다.
`rotate`는 기존 CA로 서버, 브리지, 검증 차량 인증서를 재발급하고 클러스터 Secret을 갱신한 다음
MQTT와 브리지를 순서대로 재시작한다. 이전 파일은 권한이 제한된 로컬 보관 디렉터리에 남는다.
차량에는 새 단말 인증서와 단말 키를 안전하게 설치한다. CA 개인키는 배포하지 않는다.
CA 자체가 만료될 때는 차량의 신뢰 체인 변경을 조율하고 `rotate-ca`를 사용한다.

## 로컬 검증

```bash
python3 -B -m unittest discover -s scripts/gke -p 'test_*.py'
```

이 검증에는 kubectl, Python 3.10 이상과 PyYAML이 필요하다. GCP 계정이나 클러스터가 없어도 동작한다.
