"""Deployable MQTT/clip contracts, rendered through the real Kustomize CLI."""
import subprocess
from pathlib import Path
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture(scope='module')
def resources():
    result = subprocess.run(['kubectl', 'kustomize', str(ROOT / 'k8s/overlays/clips-local')],
                            text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    return {(r['kind'], r['metadata']['name']): r for r in yaml.safe_load_all(result.stdout) if r}

def test_api_replicas_share_http_and_keep_distinct_clip_certificates(resources):
    service = resources['Service', 'gateway']['spec']
    assert {p['name']: p['port'] for p in service['ports']} == {'http': 8080, 'mgmt': 8082}
    seen = set()
    selectors = []
    for name in ('gateway', 'gateway-secondary'):
        d = resources['Deployment', name]
        assert d['spec']['replicas'] == 1
        assert d['spec']['strategy']['type'] == 'Recreate'
        pod = d['spec']['template']['spec']
        assert service['selector'].items() <= d['spec']['template']['metadata']['labels'].items()
        container = pod['containers'][0]
        assert {p['name']: p['containerPort'] for p in container['ports']} == {'http': 8080, 'mgmt': 8082}
        env = {e['name']: e for e in container['env']}
        assert env['CLIP_UPLOADS_ENABLED']['value'] == 'true'
        assert env['MANAGEMENT_SERVER_PORT']['value'] == '8082'
        assert env['MANAGEMENT_ENDPOINT_HEALTH_GROUP_READINESS_INCLUDE']['value'] == 'readinessState,postgres'
        assert '--spring.kafka.listener.auto-startup=false' in container['args']
        assert {v['name'] for v in pod['volumes']} == {'mqtt-pki'}
        identity = env['CLIP_MQTT_CLIENT_ID']['value']
        assert identity not in seen
        seen.add(identity)
        assert env['MQTT_PKI']['value'] == '/mqtt-pki'
        secret = next(v['secret']['secretName'] for v in pod['volumes'] if v['name'] == 'mqtt-pki')
        assert secret == identity + '-pki'
        selectors.append(d['spec']['selector']['matchLabels'])
    assert selectors[0] != selectors[1]

def test_broker_persists_sessions_and_requires_certificate_topic_identity(resources):
    broker = resources['StatefulSet', 'mqtt']
    assert broker['spec']['replicas'] == 1
    assert broker['spec']['volumeClaimTemplates']
    config = next(v['data'] for (kind, name), v in resources.items()
                  if kind == 'ConfigMap' and name.startswith('mqtt-config-'))
    container = broker['spec']['template']['spec']['containers'][0]
    assert container['image'] == 'emqx:5.8.8'
    assert container['volumeMounts'][-1]['mountPath'] == '/opt/emqx/data'
    for line in ('verify = verify_peer', 'fail_if_no_peer_cert = true', 'peer_cert_as_username = cn',
                 'peer_cert_as_clientid = cn', 'durable_sessions.enable = true',
                 'durable_sessions.idle_poll_interval = 200ms'):
        assert line in config['emqx.conf']
    assert 'fleet/v1/${username}/clip/request' in config['acl.conf']
    assert config['acl.conf'].rstrip().endswith('{deny, all}.')
    assert resources['Service', 'mqtt']['spec']['ports'][0]['nodePort'] == 30883

def test_presigned_https_endpoint_and_proxy_preserve_signature(resources):
    config = resources['ConfigMap', 'fleet-config']['data']
    assert config['OBJECT_STORE_PRESIGN_ENDPOINT'] == 'https://localhost:30443'
    assert resources['Service', 'minio-tls']['spec']['ports'][0]['nodePort'] == 30443
    proxy = next(v['data'] for (kind, name), v in resources.items()
                 if kind == 'ConfigMap' and name.startswith('minio-tls-config-'))
    assert 'proxy_set_header Host $http_host;' in proxy['default.conf']
    assert 'proxy_request_buffering off;' in proxy['default.conf']
    assert 'ssl_certificate_key' in proxy['default.conf']

def test_local_has_bridge_database_bootstrap_without_unrelated_flink_jobs(resources):
    pod = resources['Deployment', 'mqtt-bridge']['spec']['template']['spec']
    ingestion = pod['containers'][0]
    assert ingestion['ports'] == [{'name': 'metrics', 'containerPort': 9101}]
    assert {v['secret']['secretName'] for v in pod['volumes']} == {'mqtt-bridge-pki'}
    assert {v['name'] for v in ingestion['env']}.isdisjoint({'CLIP_DB_PASSWORD', 'MINIO_SECRET_KEY'})
    assert 'args' not in ingestion
    assert ingestion['readinessProbe']['httpGet']['path'] == '/ready'
    assert ingestion['startupProbe']['httpGet']['path'] == '/health/liveness'
    assert resources['ConfigMap', 'fleet-config']['data']['MQTT_URI'] == 'ssl://mqtt:8883'
    for name in ('mqtt-bridge', 'gateway', 'gateway-secondary'):
        container = resources['Deployment', name]['spec']['template']['spec']['containers'][0]
        mqtt = next(e for e in container['env'] if e['name'] == 'MQTT_URI')
        assert mqtt['valueFrom']['configMapKeyRef'] == {'name': 'fleet-config', 'key': 'MQTT_URI'}
    assert ('StatefulSet', 'postgres') in resources
    assert ('Job', 'minio-init') in resources
    assert ('Job', 'kafka-topics') in resources
    assert ('Job', 'flink-submit-pipelines') not in resources
    assert ('Job', 'clickhouse-schema') not in resources
    kafka = resources['StatefulSet', 'kafka']
    assert kafka['spec']['replicas'] == 1
    assert resources['Service', 'kafka']['spec']['publishNotReadyAddresses'] is True
    topics = resources['Job', 'kafka-topics']['spec']['template']['spec']['containers'][0]['command'][-1]
    assert '--replication-factor 1' in topics and 'min.insync.replicas=1' in topics
