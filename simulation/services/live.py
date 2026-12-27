"""Isolated processes shared by the Webots demo and Chrome routing test."""
from contextlib import ExitStack, contextmanager
import os
import secrets
import subprocess

from .clips import start_postgres
from .messaging import ROOT, run, free_port
from .processes import spring_service, stop_process


@contextmanager
def live_api(work, broker, port, media_url, media_api_url, *, uplink_bps=6_000_000,
             stun=None, turn=None, turn_secret=None, clips=None):
    """Launch live control, SDP exchange and optional clip handling in one API process."""
    jar = ROOT / "backend/service-api/build/libs/service-api-0.1.0.jar"
    if not jar.is_file():
        raise RuntimeError("Build the Spring API with make api-build")
    if turn and not turn_secret:
        raise ValueError("TURN_URL requires TURN_SHARED_SECRET")
    args = [
        "--management.endpoint.health.show-components=always",
        "--spring.kafka.listener.auto-startup=false",
        "--fleetsentinel.live.enabled=true", "--fleetsentinel.live.direct=true",
        f"--fleetsentinel.live.mqtt-uri=ssl://localhost:{broker[0]}",
        f"--fleetsentinel.live.pki={broker[1]}",
        f"--fleetsentinel.live.media-url={media_url}",
        f"--fleetsentinel.live.media-api-url={media_api_url}",
        f"--fleetsentinel.live.uplink-bps={uplink_bps}",
        f"--fleetsentinel.live.stun-url={stun or ''}",
        f"--fleetsentinel.live.turn-url={turn or ''}",
    ]
    args.extend(clips.api_args if clips else ["--fleetsentinel.clips.enabled=false"])
    with ExitStack() as resources:
        if clips:
            pg_port = clips.pg_port
        else:
            _, pg_port = start_postgres(resources, secrets.token_hex(6))
        args.extend([
            f"--fleetsentinel.postgres.url=jdbc:postgresql://127.0.0.1:{pg_port}/fleetsentinel",
            "--fleetsentinel.postgres.username=fleet",
            "--fleetsentinel.postgres.password=fleet-local",
        ])
        yield resources.enter_context(spring_service(
            jar, port, args, log=work / "api.log", ready="/actuator/health/liveMqtt",
            start_timeout=90, stop_timeout=20, jvm=("-Xms64m", "-Xmx384m"),
            env={**os.environ, "TURN_SHARED_SECRET": turn_secret or ""},
        ))


def start_turn(resources, ident):
    """A loopback-only STUN/TURN listener with a different secret per demo."""
    name = "fleet-turn-" + ident
    secret = secrets.token_hex(32)
    listen = free_port()
    run("docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1:{listen}:3478/udp",
        "coturn/coturn:4.6.3", "-n", "--realm=fleet.test", "--no-cli", "--no-tls", "--no-dtls",
        "--use-auth-secret", "--static-auth-secret=" + secret, "--no-multicast-peers")
    resources.callback(run, "docker", "stop", "--time", "2", name)
    return dict(stun=f"stun:127.0.0.1:{listen}", turn=f"turn:127.0.0.1:{listen}?transport=udp",
                turn_secret=secret)


def start_media_ui(resources, work, node, ident, control_port, media_port, api_port, udp_port, ui_port):
    ui_url = f"http://127.0.0.1:{ui_port}"
    config = work / 'media.yml'
    config.write_text(f'''logLevel: warn
api: yes
apiAddress: :9997
authMethod: http
authHTTPAddress: http://host.docker.internal:{control_port}/internal/live/media-auth
authHTTPExclude:
  - action: api
webrtcAddress: :8889
webrtcLocalUDPAddress: :{udp_port}
webrtcLocalTCPAddress: :{udp_port}
webrtcIPsFromInterfaces: no
webrtcAdditionalHosts: [127.0.0.1]
webrtcAllowOrigins: [{ui_url}]
rtsp: no
rtmp: no
hls: no
srt: no
paths:
  all_others:
    overridePublisher: no
''')
    container = 'fleet-live-demo-' + ident
    run('docker', 'run', '-d', '--rm', '--name', container, '--memory', '256m',
        '-p', f'127.0.0.1:{media_port}:8889', '-p', f'127.0.0.1:{api_port}:9997',
        '-p', f'127.0.0.1:{udp_port}:{udp_port}/udp', '-p', f'127.0.0.1:{udp_port}:{udp_port}/tcp',
        '-v', f'{config}:/mediamtx.yml:ro', 'bluenviron/mediamtx:1.15.4')
    resources.callback(lambda: run('docker', 'stop', '--time', '2', container))
    log = resources.enter_context((work / 'vite.log').open('w'))
    demo_env = os.environ.copy()
    demo_env.pop('VITE_API', None)
    demo_env['VITE_LIVE_API'] = f'http://127.0.0.1:{control_port}'
    vite = subprocess.Popen([node, str(ROOT / 'frontend/node_modules/vite/bin/vite.js'),
                             '--host', '127.0.0.1', '--port', str(ui_port), '--strictPort'],
                            cwd=ROOT / 'frontend', stdout=log, stderr=subprocess.STDOUT, env=demo_env)
    resources.callback(stop_process, vite, 10)
    return container
