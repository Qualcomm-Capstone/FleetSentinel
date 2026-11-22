#!/usr/bin/env python3
"""Interactive local demo using the same isolated services as the live E2E gate.

Run with PYTHONPATH=exploration exploration/.venv/bin/python exploration/scripts/live_demo.py.
The source starts only on a button press. Each run launches native Webots
with six cameras, one LiDAR and five radars; no recorded dataset is required.
Ctrl-C stops only this launcher's services. Saved objects live for this session.
"""
import asyncio
import argparse
import shutil
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import signal
import sys
import subprocess
import threading
import time
import uuid

from aiohttp import ClientSession, web
from fleetsentinel_ingest.live_control import LIVE_TOPICS, LiveControl
from fleetsentinel_ingest.mqtt_bridge import Bridge
from fleetsentinel_ingest.mqtt_runtime import KafkaWriter
from tests.test_mqtt_integration import ROOT, broker, kafka, connect, run
from tests.webots_raw_pipeline_support import clip_services, port


PAGE = """<!doctype html><html lang="ko"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FleetSentinel · Webots 센서 라이브 데모</title>
<style>*{box-sizing:border-box}body{margin:0;background:#101620;color:#edf3fb;font:16px system-ui}
main{max-width:1120px;margin:auto;padding:20px}h1{font-size:1.45rem}p{line-height:1.6;color:#bbcbdc}
button,a{font:inherit}button{padding:12px 18px;background:#70e0bd;color:#10251e;border:0;border-radius:8px;cursor:pointer}
button:disabled{opacity:.45;cursor:default}iframe{width:100%;height:810px;border:1px solid #34465a;border-radius:12px;background:#101620}
.bar{display:flex;align-items:center;gap:15px;flex-wrap:wrap;margin:16px 0}a{color:#88d9ff}li{margin:10px 0;overflow-wrap:anywhere}
@media(max-width:600px){main{padding:12px}iframe{height:850px}}</style>
<main><h1>FleetSentinel · Webots 센서 라이브</h1>
<p>Webots에서 카메라 6대·LiDAR 1대·Radar 5대로 21초 주행을 새로 시뮬레이션합니다. 버튼으로 시작한 뒤 아래에서 <b>라이브 시작</b>을 누르세요.
5초 이상 시청한 뒤 저장할 초를 <b>5</b>로 바꾸고 <b>영상 구간 저장</b>을 눌러보세요.</p>
<div class="bar"><button id="start">Webots 주행 시작</button><strong id="state">준비 중</strong></div>
<p>라이브 시청을 우선하므로 원본 업로드는 시청 종료 또는 주행 종료 후 진행됩니다.
시뮬레이션 시간과 실제 경과 시간은 다릅니다. 종료 후 30초 동안 저장 요청을 처리합니다.</p>
<iframe id="viewer" title="차량 라이브 관제" src="UI_URL/live.html?vehicle=vehicle-1&amp;view=live"></iframe>
<h2>서버에 저장된 원본</h2><p>영상 저장은 선택한 카메라 프레임을, 분석 저장은 같은 구간의 카메라와 센서 데이터를 MCAP 파일에 담습니다.
아래 링크에서 로컬 오브젝트 스토리지에 저장된 파일을 다운로드할 수 있습니다. 데모 종료 시 서버 저장소도 종료됩니다.</p>
<ul id="objects"></ul><p id="error" role="alert"></p></main>
<script>
const button=document.querySelector('#start'),state=document.querySelector('#state'),errors=document.querySelector('#error');
button.onclick=async()=>{button.disabled=true;try{const r=await fetch('/demo/start',{method:'POST'});const s=await r.json();if(!r.ok)throw Error(s.error);const viewer=document.querySelector('#viewer'),url=new URL(viewer.src);url.searchParams.set('run',s.run);viewer.src=url.href;}catch(e){errors.textContent=e.message}finally{await update()}};
async function update(){try{const r=await fetch('/demo/status');const s=await r.json();button.disabled=s.running||s.starting;button.textContent=s.run?'Webots 다시 실행':'Webots 주행 시작';state.textContent=s.error?'실행 오류':s.running?`${s.run}회차 · 실행 중 · 실제 경과 ${s.elapsed.toFixed(1)}초`:s.run?`${s.run}회차 종료 · 다시 실행 가능`:'실행 대기 · 버튼을 눌러 시작';errors.textContent=s.error||'';const list=document.querySelector('#objects');list.replaceChildren();for(const o of s.objects){const li=document.createElement('li'),a=document.createElement('a');a.href='/demo/object?key='+encodeURIComponent(o.Key);a.textContent=`${o.Key.split('/').pop()} · ${(o.Size/1048576).toFixed(2)} MiB`;li.append(a);list.append(li)}if(!s.objects.length)list.textContent='아직 업로드된 원본이 없습니다.'}catch(e){errors.textContent='데모 서버 연결 확인 중: '+e.message}}
setInterval(update,1000);update();</script></html>"""


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--node', default=shutil.which('node'), help='Node >=20.19 or >=22.12 executable')
    args = parser.parse_args()
    if not args.node:
        parser.error('Node.js is required')
    version = subprocess.check_output([args.node, '--version'], text=True).strip().lstrip('v')
    major, minor = map(int, version.split('.')[:2])
    if not (major == 20 and minor >= 19 or major == 22 and minor >= 12 or major >= 24):
        parser.error(f'Node {version} is unsupported by Vite; specify --node with a supported executable')
    ident = uuid.uuid4().hex[:12]
    work = ROOT / 'data/live-demo' / ident
    work.mkdir(parents=True)
    (work / 'pid').write_text(str(os.getpid()))
    control_port, media_port, api_port, udp_port, ui_port = [port() for _ in range(5)]
    media_url, ui_url = f'http://127.0.0.1:{media_port}', f'http://127.0.0.1:{ui_port}'
    stop = threading.Event()
    start = threading.Event()
    state = dict(run=0, running=False, starting=False, elapsed=0., error=None)
    stopped = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stopped.set)
    with ExitStack() as resources:
        mqtt = resources.enter_context(contextmanager(broker.__wrapped__)(work))
        bootstrap = resources.enter_context(contextmanager(kafka.__wrapped__)())
        services = resources.enter_context(clip_services(broker=mqtt, bootstrap=bootstrap,
            topic='telemetry.records', vehicle='vehicle-1', tmp_path=work, evidence_dir=work,
            run_id=ident, raw_report=dict(files=[], cleanup_errors=[])))
        bridge_conn = connect(mqtt, 'bridge', ['$share/ingestion/fleet/v1/+/up/+'])
        resources.callback(bridge_conn.close)
        writer = KafkaWriter(bootstrap)
        resources.callback(writer.close)
        bridge = Bridge(writer, bridge_conn.publish)
        operator = connect(mqtt, 'command-service', LIVE_TOPICS)
        resources.callback(operator.close)
        control = LiveControl(work / 'control.sqlite', operator, media_url, media_api_url=f'http://127.0.0.1:{api_port}')
        app = control.app()

        async def home(request):
            return web.Response(text=PAGE.replace('UI_URL', ui_url), content_type='text/html')

        async def begin(request):
            if state['running'] or state['starting']:
                return web.json_response({'error':'이미 재생 중입니다.'}, status=409)
            if state['error']:
                return web.json_response({'error':state['error']}, status=503)
            state['starting'] = True
            start.set()
            return web.json_response({'run':state['run'] + 1})

        async def status(request):
            objects = await asyncio.to_thread(services.s3.list_objects_v2, Bucket='fleet-raw')
            return web.json_response(dict(state, objects=[{'Key':o['Key'], 'Size':o['Size']} for o in objects.get('Contents', [])]))

        async def download(request):
            key = request.query.get('key', '')
            if not key.startswith('v1/vehicle_id=vehicle-1/'):
                raise web.HTTPNotFound()
            try:
                obj = await asyncio.to_thread(services.s3.get_object, Bucket='fleet-raw', Key=key)
            except services.s3.exceptions.NoSuchKey:
                raise web.HTTPNotFound()
            response = web.StreamResponse(headers={'Content-Type':'application/octet-stream', 'Content-Disposition':'attachment; filename="' + Path(key).name + '"'})
            await response.prepare(request)
            with obj['Body'] as body:
                while block := await asyncio.to_thread(body.read, 1024 * 1024):
                    await response.write(block)
            await response.write_eof()
            return response

        app.add_routes([web.get('/', home), web.post('/demo/start', begin), web.get('/demo/status', status), web.get('/demo/object', download)])
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        await web.TCPSite(runner, '127.0.0.1', control_port).start()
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
        vite = subprocess.Popen([args.node, str(ROOT / 'frontend/node_modules/vite/bin/vite.js'), '--host', '127.0.0.1', '--port', str(ui_port), '--strictPort'], cwd=ROOT / 'frontend', stdout=log, stderr=subprocess.STDOUT, env={**os.environ, 'VITE_LIVE_API':f'http://127.0.0.1:{control_port}'})
        def close_vite():
            vite.terminate()
            try:
                vite.wait(timeout=10)
            except subprocess.TimeoutExpired:
                vite.kill()
                vite.wait(timeout=5)
        resources.callback(close_vite)

        def produce():
            process = output = None
            run_dir = None
            started = 0
            try:
                while not stop.is_set():
                    if start.is_set():
                        start.clear()
                        state['run'] += 1
                        run_dir = work / f"webots-{state['run']}"
                        run_dir.mkdir()
                        output = (run_dir / 'launcher.log').open('w')
                        command = [sys.executable, str(ROOT / 'exploration/scripts/webots_ingest.py'),
                            '--state-dir', str(run_dir), '--profile', 'nuscenes', '--timing', 'simulation',
                            '--pki', str(mqtt[1]), '--port', str(mqtt[0]), '--vehicle', 'vehicle-1',
                            '--media-url', media_url, '--object-ca', str(services.pki / 'ca/ca.crt'),
                            '--post-capture-seconds', '30', '--drain-timeout', '120']
                        process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT,
                                                   start_new_session=True)
                        started = time.monotonic()
                        state.update(running=True, starting=False, elapsed=0.)
                    bridge_conn.drain(bridge.receive)
                    writer.poll()
                    if process:
                        state['elapsed'] = time.monotonic() - started
                        code = process.poll()
                        if code is not None:
                            output.close()
                            output = None
                            process = None
                            state['running'] = False
                            if code:
                                raise RuntimeError(f"Webots exited {code}; see {run_dir / 'launcher.log'}")
                            state['result'] = json.loads((run_dir / 'result.json').read_text())
                    time.sleep(.003)
            except Exception as error:
                state.update(error=repr(error), running=False, starting=False)
                print('WEBOTS_ERROR', repr(error), flush=True)
            finally:
                if process is not None and process.poll() is None:
                    # Only this launcher's dedicated process group, including Webots.
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait(timeout=5)
                if output:
                    output.close()
        worker = threading.Thread(target=produce, name='demo-webots', daemon=True)
        worker.start()
        def close_worker():
            stop.set()
            worker.join(timeout=15)
            if worker.is_alive():
                raise RuntimeError('demo acquisition did not stop')
        resources.callback(close_worker)
        async with ClientSession() as http:
            for _ in range(100):
                try:
                    async with http.get(ui_url + '/live.html') as response:
                        if response.status == 200:
                            break
                except OSError:
                    pass
                await asyncio.sleep(.1)
            else:
                raise RuntimeError('viewer startup failed')
        url = f'http://127.0.0.1:{control_port}/'
        (ROOT / 'data/live-demo/current.json').write_text(json.dumps(dict(url=url, ui_url=ui_url, work=str(work), pid=os.getpid(), containers=services.containers + [container, mqtt[2]])))
        print('DEMO_READY ' + url, flush=True)
        try:
            await stopped.wait()
        finally:
            await runner.cleanup()


if __name__ == '__main__':
    asyncio.run(main())
