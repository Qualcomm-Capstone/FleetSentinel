"""Disposable PostgreSQL and HTTPS object storage for the control API."""
from contextlib import ExitStack, contextmanager
import subprocess
from types import SimpleNamespace
import time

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


def start_postgres(resources, run_id, network='bridge'):
    """Start the database shared by viewer sessions, command dispatch and clip jobs."""
    name = f'fleet-api-pg-{run_id}'
    port = free_port()
    run('docker', 'run', '-d', '--name', name, '--network', network,
        '--memory', '256m', '-p', f'127.0.0.1:{port}:5432',
        '-e', 'POSTGRES_DB=fleetsentinel', '-e', 'POSTGRES_USER=fleet', '-e', 'POSTGRES_PASSWORD=fleet-local',
        'postgres:17.11-alpine', '-c', 'shared_buffers=32MB', '-c', 'max_connections=30')
    resources.callback(run, 'docker', 'rm', '-f', '-v', name)

    def ready():
        try:
            run('docker', 'exec', name, 'pg_isready', '-h', '127.0.0.1', '-U', 'fleet', '-d', 'fleetsentinel')
            return True
        except subprocess.CalledProcessError:
            return False

    _wait(ready, 60, 'PostgreSQL')
    return name, port


@contextmanager
def clip_services(*, broker, bootstrap, tmp_path, run_id):
    work = tmp_path / 'clips'
    work.mkdir()
    network = f'fleet-webots-{run_id}'
    containers = []
    obj, tls = free_port(), free_port()
    minio_name, tls_name = [f'fleet-webots-{role}-{run_id}' for role in ('minio', 'https')]

    def start(name, *args):
        run('docker', 'run', '-d', '--name', name, '--network', network, *args)
        containers.append(name)
        resources.callback(run, 'docker', 'rm', '-f', '-v', name)

    with ExitStack() as resources:
        run('docker', 'network', 'create', network)
        resources.callback(run, 'docker', 'network', 'rm', network)
        pg_name, pg_port = start_postgres(resources, run_id, network)
        containers.append(pg_name)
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
        run('env', f'PKI_DIR={pki}', 'bash', str(ROOT / 'scripts/gen-certs.sh'))
        nginx = work / 'https.conf'
        nginx.write_text((ROOT / 'infra/minio-tls.conf').read_text().replace(
            'http://minio:9000', f'http://{minio_name}:9000').replace('listen 9443 ssl;', 'listen 9443 ssl;\n    access_log off;'))
        start(tls_name, '--memory', '64m', '-p', f'127.0.0.1:{tls}:9443',
              '-v', f'{nginx}:/etc/nginx/conf.d/default.conf:ro',
              '-v', f'{pki / "server"}:/pki/server:ro', 'nginx:1.30.6-alpine')
        api_args = [
            '--spring.profiles.active=local',
            f'--spring.kafka.bootstrap-servers={bootstrap}',
            '--fleetsentinel.clips.enabled=true',
            '--fleetsentinel.clips.topic=telemetry.records',
            f'--fleetsentinel.clips.mqtt.uri=ssl://localhost:{broker[0]}',
            f'--fleetsentinel.clips.mqtt.pki-directory={broker[1]}',
            f'--fleetsentinel.object-store.endpoint=http://127.0.0.1:{obj}',
            f'--fleetsentinel.object-store.presign-endpoint=https://localhost:{tls}',
            '--fleetsentinel.object-store.access-key=admin',
            '--fleetsentinel.object-store.secret-key=password',
        ]
        yield SimpleNamespace(s3=s3, pki=pki, containers=containers, api_args=api_args, pg_port=pg_port)
