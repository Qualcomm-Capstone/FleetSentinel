"""Isolated processes shared by the Webots demo and Chrome routing test."""
from contextlib import contextmanager
import os
import secrets
import subprocess
import time
import urllib.request

from fleetsentinel_ingest.live_signaling import Signaling
from tests.test_mqtt_integration import ROOT, run
from tests.webots_raw_pipeline_support import port


@contextmanager
def signaling(work, *, stun=None, turn=None, turn_secret=None):
    jar = ROOT / "backend/service-signaling/build/libs/service-signaling-0.1.0.jar"
    secret = secrets.token_urlsafe(32)
    listen = port()
    url = f"http://127.0.0.1:{listen}"
    with (work / "signaling.log").open("w") as output:
        service = subprocess.Popen(["java", "-jar", str(jar), f"--server.port={listen}"],
            stdout=output, stderr=subprocess.STDOUT, env={**os.environ, "SIGNALING_SECRET": secret})
        try:
            for _ in range(150):
                if service.poll() is not None:
                    raise RuntimeError("Spring signaling failed to start, run make signaling-build")
                try:
                    with urllib.request.urlopen(url + "/ready", timeout=1):
                        break
                except OSError:
                    time.sleep(.2)
            else:
                raise TimeoutError("Spring signaling startup timed out")
            yield Signaling(url, secret, stun=stun, turn=turn, turn_secret=turn_secret)
        finally:
            service.terminate()
            try:
                service.wait(timeout=8)
            except subprocess.TimeoutExpired:
                service.kill()
                service.wait()


def start_turn(resources, ident):
    """A loopback-only STUN/TURN listener with a different secret per demo."""
    name = "fleet-turn-" + ident
    secret = secrets.token_hex(32)
    listen = port()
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
    vite = subprocess.Popen([node, str(ROOT / 'frontend/node_modules/vite/bin/vite.js'), '--host', '127.0.0.1', '--port', str(ui_port), '--strictPort'], cwd=ROOT / 'frontend', stdout=log, stderr=subprocess.STDOUT, env={**os.environ, 'VITE_LIVE_API':f'http://127.0.0.1:{control_port}'})
    def close_vite():
        vite.terminate()
        try:
            vite.wait(timeout=10)
        except subprocess.TimeoutExpired:
            vite.kill()
            vite.wait(timeout=5)
    resources.callback(close_vite)
    return container
