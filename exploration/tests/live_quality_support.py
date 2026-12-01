"""Live WebRTC measurements, not HTTP request latency or reconstructed metrics.

Raw 500 ms observations are persisted before export to a 1 s Prometheus scrape.
Counter deltas never cross a PeerConnection / SSRC reset. Missing observations
stay missing; stale video continues to accrue picture age.
"""
import asyncio
from dataclasses import replace
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import time

from aiohttp import web, ClientSession
import psutil


def repeated_camera_events(events, seconds):
    selected = [e for e in events if e.kind != 'raw' or e.channel in ('/camera/CAM_FRONT', '/camera/CAM_BACK')]
    origin = selected[0].sensor_time
    period = selected[-1].sensor_time - origin + 83_333
    for cycle in range(math.ceil(seconds * 1_000_000 / period)):
        for event in selected:
            timestamp = event.sensor_time - origin + cycle * period
            if timestamp >= seconds * 1_000_000:
                return
            row = dict(event.row, sensor_time=timestamp) if event.row else None
            yield replace(event, sensor_time=timestamp, row=row)


def counter_rate(previous, current, field, seconds):
    if previous is None or seconds <= 0 or field not in current or field not in previous:
        return None
    if current.get('id') != previous.get('id') or current[field] < previous[field]:
        return None
    return (current[field] - previous[field]) / seconds


def percentile(values, p):
    values = sorted(v for v in values if v is not None and math.isfinite(v))
    return values[max(0, math.ceil(len(values) * p) - 1)] if values else None


def measured_rows(rows):
    return [r for r in rows if r['phase'] in ('baseline', 'limited', 'recovery')]


def max_sample_interval(rows):
    return max((b['time']-a['time'] for a,b in zip(rows, rows[1:])), default=0)


class QualityObserver:
    def __init__(self, run_id, evidence, live, pages, pids, container, proxy, report):
        self.run_id, self.evidence, self.live, self.pages = run_id, evidence, live, pages
        self.container, self.proxy, self.report = container, proxy, report
        self.pids = {'edge_harness': os.getpid(), 'viewer_a': pids[0], 'viewer_b': pids[1]}
        self.process_previous = {}
        self.previous = {}
        self.phase = 'setup'
        self.phase_code = 0
        self.rows, self.events = [], []
        self.text = ''
        self.errors = []
        self.resource_sample = {}
        self.stopped = False
        self.raw = (evidence / 'quality-samples.jsonl').open('w')
        root = Path(__file__).resolve().parents[2]
        report['quality_source_hashes'] = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [Path(__file__), root/'exploration/tests/test_live_media_integration.py',
                      root/'exploration/fleetsentinel_ingest/live_codec.py', root/'exploration/fleetsentinel_ingest/live_media.py']}

    async def start(self):
        app = web.Application()
        async def metrics(request):
            return web.Response(text=self.text, content_type='text/plain')
        app.router.add_get('/metrics', metrics)
        self.server = web.AppRunner(app, access_log=None)
        await self.server.setup()
        await web.TCPSite(self.server, '0.0.0.0', 19110).start()
        self.transition('setup', 0)
        self.task = asyncio.create_task(self.collect())
        self.resource_task = asyncio.create_task(self.resources())
        async with ClientSession() as http:
            for _ in range(15):
                async with http.get('http://127.0.0.1:19090/api/v1/query', params={'query': 'up{job="live-quality"}'}) as r:
                    result = (await r.json())['data']['result']
                if result and result[0]['value'][1] == '1':
                    self.report['quality_preflight'] = {'prometheus_up': True, 'h264': True,
                        'platform': platform.platform(), 'cpu_count': os.cpu_count(),
                        'memory_available_bytes': psutil.virtual_memory().available,
                        'source': self.report['source_kind'], 'shared_host': True,
                        'media_image': 'bluenviron/mediamtx:1.15.4', 'sample_seconds': .5,
                        'scrape_seconds': 1, 'phase_seconds': [15, 30, 30],
                        'network': 'UDP proxy egress filter to media IP; netem rate/delay/loss'}
                    return
                await asyncio.sleep(1)
        raise AssertionError('Prometheus must scrape the observer before starting the measured run')

    def transition(self, name, code):
        self.phase, self.phase_code = name, code
        self.events.append(dict(time=time.time(), name=name, code=code))
        (self.evidence / 'quality-events.json').write_text(json.dumps(self.events, indent=2))

    async def resources(self):
        while not self.stopped:
            started = time.monotonic()
            try:
                sample = {'time': time.time()}
                for name, pid in self.pids.items():
                    processes = [psutil.Process(pid)]
                    if name.startswith('viewer'):
                        processes += processes[0].children(recursive=True)
                    cpu, rss = 0., 0
                    for process in processes:
                        try:
                            times = process.cpu_times()
                            total = times.user + times.system
                            now = time.monotonic()
                            key = (process.pid, process.create_time())
                            prior = self.process_previous.get(key)
                            if prior:
                                cpu += max(0, total - prior[0]) / max(.001, now - prior[1]) * 100
                            self.process_previous[key] = (total, now)
                            rss += process.memory_info().rss
                        except (psutil.NoSuchProcess, psutil.AccessDenied):
                            pass
                    sample[name] = dict(cpu_percent=cpu, rss_bytes=rss)
                output = await asyncio.to_thread(subprocess.check_output,
                    ['docker', 'stats', '--no-stream', '--format', '{{json .}}', self.container], text=True, timeout=8)
                media = json.loads(output)
                sample['media'] = dict(cpu_percent=float(media['CPUPerc'].rstrip('%')), memory=media['MemUsage'])
                usage = media['MemUsage'].split('/')[0].strip()
                for unit, multiplier in [('GiB', 1024**3), ('MiB', 1024**2), ('KiB', 1024), ('B', 1)]:
                    if usage.endswith(unit):
                        sample['media']['rss_bytes'] = float(usage[:-len(unit)]) * multiplier
                        break
                output = await asyncio.to_thread(subprocess.check_output,
                    ['docker', 'exec', self.proxy, 'tc', '-j', '-s', 'qdisc', 'show', 'dev', 'eth0'], text=True, timeout=5)
                sample['qdisc'] = json.loads(output)
                self.resource_sample = sample
            except Exception as exc:
                self.errors.append('resources: ' + repr(exc))
            await asyncio.sleep(max(.1, 2 - (time.monotonic() - started)))

    async def collect(self):
        while not self.stopped:
            start = time.monotonic()
            try:
                browsers = {}
                for name, page in self.pages.items():
                    browsers[name] = await page.evaluate('''async () => {
                      const m = document.querySelector('[data-testid="live-metrics"]');
                      const pc = window.liveTestPeers.at(-1);
                      const stats = pc && pc.connectionState !== 'closed' ? [...(await pc.getStats()).values()] : [];
                      const transport = stats.find(s=>s.type==='transport' && s.selectedCandidatePairId);
                      const pair = stats.find(s=>s.id===transport?.selectedCandidatePairId);
                      const candidate = stats.find(s=>s.id===pair?.remoteCandidateId);
                      return {time:Date.now()/1000, capture:Number(m?.dataset.captureUs)||null,
                        remote_protocol:candidate?.protocol, remote_address:candidate?.address,
                        callback_age_ms:Number(m?.dataset.ageMs)||0,
                        first_ms:Number(m?.dataset.firstMs)||null,
                        peer:window.liveTestPeers.length,
                        state:pc?.connectionState,
                        inbound:stats.find(s=>s.type==='inbound-rtp' && s.kind==='video')||null};
                    }''')
                row = dict(time=time.time(), phase=self.phase, phase_code=self.phase_code,
                           senders=self.live.status()['cameras'], browsers=browsers,
                           resources=self.resource_sample, collect_seconds=time.monotonic()-start)
                self.derive(row)
                self.rows.append(row)
                self.raw.write(json.dumps(row, separators=(',', ':')) + '\n')
                self.raw.flush()
                self.render(row)
            except Exception as exc:
                self.errors.append('sample: ' + repr(exc))
            await asyncio.sleep(max(.01, .5 - (time.monotonic() - start)))

    def derive(self, row):
        for name, b in row['browsers'].items():
            b['picture_age_seconds'] = b['time'] - b['capture']/1e6 if b['capture'] else None
            current = b['inbound']
            prior = self.previous.get(name)
            b['receive_bps'] = b['decode_fps'] = b['freeze_seconds_delta'] = b['decode_ms'] = b['jitter_buffer_ms'] = None
            if current and prior and b['peer'] == prior['peer']:
                old = prior['inbound']
                dt = (current['timestamp'] - old['timestamp']) / 1000 if old else 0
                rate = counter_rate(old, current, 'bytesReceived', dt)
                b['receive_bps'] = rate * 8 if rate is not None else None
                b['decode_fps'] = counter_rate(old, current, 'framesDecoded', dt)
                freeze = counter_rate(old, current, 'totalFreezesDuration', dt)
                b['freeze_seconds_delta'] = freeze * dt if freeze is not None else None
                for total, count, target in [('totalDecodeTime', 'framesDecoded', 'decode_ms'),
                        ('jitterBufferDelay', 'jitterBufferEmittedCount', 'jitter_buffer_ms')]:
                    value = counter_rate(old, current, total, dt)
                    denominator = counter_rate(old, current, count, dt)
                    if value is not None and denominator and denominator > 0:
                        b[target] = value / denominator * 1000
            self.previous[name] = b
        for name, s in row['senders'].items():
            prior = self.previous.get('sender:' + name)
            s['send_bps'] = s['encode_ms'] = None
            if prior and s.get('stream') == prior.get('stream'):
                dt = row['time'] - prior['_sample_time']
                rate = counter_rate(prior, s, 'outbound_bytes', dt)
                s['send_bps'] = rate * 8 if rate is not None else None
                calls = s.get('encode_calls', 0) - prior.get('encode_calls', 0)
                if calls > 0:
                    s['encode_ms'] = (s['encode_seconds'] - prior['encode_seconds']) / calls * 1000
            s['_sample_time'] = row['time']
            self.previous['sender:' + name] = s

    def render(self, row):
        lines = []
        def metric(name, value, **labels):
            if value is None or not math.isfinite(value):
                return
            labels = dict(run=self.run_id, **labels)
            label_text = ','.join(k+'='+json.dumps(str(v)) for k,v in labels.items())
            lines.append(f'fleet_live_{name}{{{label_text}}} {value}')
        metric('phase', self.phase_code)
        metric('sample_timestamp_seconds', row['time'])
        metric('collect_seconds', row['collect_seconds'])
        metric('network_limit_bps', 700000 if self.phase == 'limited' else 0)
        for name,b in row['browsers'].items():
            for field in ['picture_age_seconds','receive_bps','decode_fps','decode_ms','jitter_buffer_ms','first_ms','peer']:
                metric(field, b.get(field), viewer=name)
            for field in ['jitter','packetsLost','framesDropped','freezeCount','totalFreezesDuration','frameWidth','frameHeight']:
                metric('receiver_'+field, (b['inbound'] or {}).get(field), viewer=name)
        for camera,s in row['senders'].items():
            # Export cumulative bytes, not a 500ms delta that a 1s scraper can alias.
            metric('outbound_bytes_total', s.get('outbound_bytes'), camera=camera)
            metric('encode_calls_total', s.get('encode_calls'), camera=camera)
            metric('encode_seconds_total', s.get('encode_seconds'), camera=camera)
            for field in ['send_bps','encoder_bitrate_bps','rtcp_rtt_ms','rtcp_fraction_lost','encode_ms','retransmitted_packets','nacked_packets']:
                metric(field, s.get(field), camera=camera)
        for component,values in row['resources'].items():
            if component in self.pids or component=='media':
                for field in ['cpu_percent','rss_bytes']:
                    metric(field, values.get(field), component=component)
        for qdisc in row['resources'].get('qdisc',[]):
            if qdisc.get('kind')=='netem':
                for field in ['drops','backlog','qlen','bytes','packets']:
                    metric('qdisc_'+field, qdisc.get(field))
        self.text = '\n'.join(lines)+'\n'

    async def stop(self):
        self.stopped = True
        await self.task
        await self.resource_task
        await self.server.cleanup()
        self.raw.close()
        measured = measured_rows(self.rows)
        summary = dict(events=self.events, errors=self.errors, samples=len(self.rows),
                       measured_samples=len(measured),
                       max_sample_interval_seconds=max_sample_interval(measured),
                       max_all_sample_interval_seconds=max_sample_interval(self.rows), phases={})
        for phase in ['baseline','limited','recovery']:
            rows = [r for r in self.rows if r['phase']==phase]
            viewers = {}
            for viewer in self.pages:
                values = [r['browsers'][viewer] for r in rows]
                ages = [v['picture_age_seconds'] for v in values]
                observed = [v for v in values if v['picture_age_seconds'] is not None]
                viewers[viewer] = dict(samples=len(observed), age_p50=percentile(ages,.5), age_p95=percentile(ages,.95),
                    age_max=percentile(ages,1), age_over_1s_ratio=sum(v['picture_age_seconds']>1 for v in observed)/max(1,len(observed)),
                    fps_p50=percentile([v['decode_fps'] for v in values],.5),
                    receive_bps_p50=percentile([v['receive_bps'] for v in values],.5),
                    peer_changes=max((v['peer'] for v in values),default=0)-min((v['peer'] for v in values),default=0))
            summary['phases'][phase] = viewers
        path = self.evidence/'qdisc-limited.json'
        qdisc = next((q for q in json.loads(path.read_text()) if q['kind']=='netem'), {}) if path.exists() else {}
        # Tiny STUN/RTCP traffic alone does not prove that the video traversed the shaper.
        summary['shaped_bytes'] = qdisc.get('bytes',0)
        summary['udp_only'] = all(b.get('remote_protocol')=='udp' for r in self.rows if r['phase']!='setup'
                                  for b in r['browsers'].values() if b.get('state')=='connected')
        summary['valid'] = (not self.errors and len(measured)>100 and summary['max_sample_interval_seconds']<2
                            and summary['shaped_bytes']>500_000 and summary['udp_only'])
        summary['slo'] = {phase: all(v['age_p95'] is not None and v['age_p95']<=1 for v in viewers.values())
                          for phase,viewers in summary['phases'].items()}
        self.report['quality'] = summary
        (self.evidence/'quality-summary.json').write_text(json.dumps(summary, indent=2))


async def run_network_profile(observer, proxy, destination, udp_port, run):
    async def tc(*args):
        return await asyncio.to_thread(run, 'docker','exec',proxy,'tc',*args)
    observer.transition('baseline',1)
    await asyncio.sleep(15)
    await tc('qdisc','add','dev','eth0','root','handle','1:','prio')
    try:
        await tc('qdisc','add','dev','eth0','parent','1:3','handle','30:','netem',
                 'limit','40','delay','50ms','10ms','loss','1%','rate','700kbit','seed','42')
        await tc('filter','add','dev','eth0','parent','1:','protocol','ip','prio','1','u32',
                 'match','ip','dst',destination+'/32','match','ip','dport',str(udp_port),'0xffff','flowid','1:3')
        observer.transition('limited',2)
        await asyncio.sleep(30)
        (observer.evidence/'qdisc-limited.json').write_text(await tc('-j','-s','qdisc','show','dev','eth0'))
    finally:
        await tc('qdisc','del','dev','eth0','root')
    observer.transition('recovery',3)
    await asyncio.sleep(30)
