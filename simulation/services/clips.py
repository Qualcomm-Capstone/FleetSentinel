"""Isolated clip upload service and its local PostgreSQL and object storage."""
from contextlib import ExitStack, contextmanager
import json
from types import SimpleNamespace
import subprocess
import time
import urllib.request

import boto3
from botocore.config import Config

from .messaging import ROOT, free_port, run

MINIO_IMAGE = 'fleet-minio:RELEASE.2025-04-08T15-41-24Z'


def _wait(ready, timeout, name):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if ready():
            return
        time.sleep(.2)
    raise TimeoutError(f'{name} startup timed out')


@contextmanager
def clip_services(*, broker, bootstrap, tmp_path, run_id):
    work = tmp_path / 'clips'
    work.mkdir()
    containers = []
    pg, obj, tls, health = [free_port() for _ in range(4)]
    pg_name, minio_name, tls_name = [f'fleet-webots-{role}-{run_id}' for role in ('pg', 'minio', 'https')]

    def start(name, *args):
        run('docker', 'run', '-d', '--name', name, '--network', 'fleet', *args)
        containers.append(name)
        resources.callback(run, 'docker', 'rm', '-f', '-v', name)

    with ExitStack() as resources:
        start(pg_name, '--memory', '256m', '-p', f'127.0.0.1:{pg}:5432',
              '-e', 'POSTGRES_DB=fleetsentinel', '-e', 'POSTGRES_USER=fleet', '-e', 'POSTGRES_PASSWORD=fleet-local',
              'postgres:17.11-alpine', '-c', 'shared_buffers=32MB', '-c', 'max_connections=30')
        start(minio_name, '--memory', '512m', '-p', f'127.0.0.1:{obj}:9000',
              '-e', 'MINIO_ROOT_USER=admin', '-e', 'MINIO_ROOT_PASSWORD=password',
              '-v', '/data', MINIO_IMAGE, 'server', '/data', '--address', ':9000')
        s3 = boto3.client('s3', endpoint_url=f'http://127.0.0.1:{obj}', region_name='us-east-1',
                          aws_access_key_id='admin', aws_secret_access_key='password',
                          config=Config(signature_version='s3v4', retries={'max_attempts': 0},
                                        connect_timeout=2, read_timeout=10, s3={'addressing_style': 'path'}))

        def ready():
            try:
                s3.list_buckets()
                return True
            except Exception:
                return False
        resources.callback(s3.close)
        _wait(ready, 60, 'MinIO')
        s3.create_bucket(Bucket='fleet-raw')
        pki = work / 'pki'
        run('env', f'PKI_DIR={pki}', 'bash', str(ROOT / 'scripts/gen-certs.sh'), 'vehicle-1')
        nginx = work / 'https.conf'
        nginx.write_text((ROOT / 'infra/minio-tls.conf').read_text().replace(
            'http://minio:9000', f'http://{minio_name}:9000').replace('listen 9443 ssl;', 'listen 9443 ssl;\n    access_log off;'))
        start(tls_name, '--memory', '64m', '-p', f'127.0.0.1:{tls}:9443',
              '-v', f'{nginx}:/etc/nginx/conf.d/default.conf:ro',
              '-v', f'{pki / "server"}:/pki/server:ro', 'nginx:1.30.6-alpine')
        jar = ROOT / 'backend/service-clip-upload/build/libs/service-clip-upload-0.1.0.jar'
        log = resources.enter_context((tmp_path / 'gateway.log').open('w'))
        args = ['java', '-Xms64m', '-Xmx384m', '-jar', str(jar), '--spring.profiles.active=local',
                f'--spring.datasource.url=jdbc:postgresql://127.0.0.1:{pg}/fleetsentinel',
                '--spring.datasource.username=fleet', '--spring.datasource.password=fleet-local',
                f'--spring.kafka.bootstrap-servers={bootstrap}',
                '--fleetsentinel.gateway.topics.records=telemetry.records',
                f'--fleetsentinel.object-store.endpoint=http://127.0.0.1:{obj}',
                f'--fleetsentinel.object-store.presign-endpoint=https://localhost:{tls}',
                '--fleetsentinel.object-store.access-key=admin', '--fleetsentinel.object-store.secret-key=password',
                f'--fleetsentinel.clips.mqtt.uri=ssl://localhost:{broker[0]}',
                f'--fleetsentinel.clips.mqtt.pki-directory={broker[1]}',
                f'--spring.ssl.bundle.pem.gateway.keystore.certificate=file:{pki}/server/server.crt',
                f'--spring.ssl.bundle.pem.gateway.keystore.private-key=file:{pki}/server/server.key',
                f'--spring.ssl.bundle.pem.gateway.truststore.certificate=file:{pki}/ca/ca.crt',
                '--spring.grpc.server.port=0', '--server.port=0', '--server.address=127.0.0.1',
                f'--management.server.port={health}', '--management.server.address=127.0.0.1']
        process = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)

        def gateway_ready():
            if process.poll() is not None:
                raise RuntimeError('Clip upload service exited. See gateway.log')
            try:
                with urllib.request.urlopen(f'http://127.0.0.1:{health}/actuator/health/readiness', timeout=2) as response:
                    return json.load(response)['status'] == 'UP'
            except OSError:
                return False

        try:
            _wait(gateway_ready, 90, 'clip upload service')
            yield SimpleNamespace(s3=s3, pki=pki, containers=containers)
        finally:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
