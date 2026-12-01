"""Measured finite fleet burst using real edge upload workers and unchanged MCAPs.

This is a co-located capacity observation, not a maximum-throughput benchmark.
"""
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import shutil
import subprocess
import threading
import time
from urllib.parse import urlsplit

import boto3
from botocore.config import Config

from fleetsentinel_ingest.clip_mqtt import MqttClipTransport
from fleetsentinel_ingest.clip_upload import ClipUploader, PART_BYTES, RATE_BYTES
from fleetsentinel_ingest.raw_store import RawStore, file_sha256
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.mqtt_contract import Batch
from tests.test_mqtt_integration import ROOT, connect, run
from tests.webots_raw_pipeline_support import inspect_capture, validate_references


def distribution(values):
    values = sorted(values)
    if not values:
        return dict(count=0)
    return dict(count=len(values), min=values[0], p50=values[math.ceil(len(values)*.5)-1],
                p95=values[math.ceil(len(values)*.95)-1], max=values[-1])


def seal_plan(directory, count, provenance):
    plan = dict(question=f'Can {count} concurrent vehicles finish raw uploads while replaying real signals without loss?',
        runner_sha256={name:hashlib.sha256((Path(__file__).parent/name).read_bytes()).hexdigest()
                       for name in ('test_webots_pipeline_live.py','webots_fleet_load_support.py','webots_raw_pipeline_support.py')},
        type='finite concurrent backlog burst with paced signal replay', vehicles=count,
        source=provenance, same_scene_reused=True, raw_files_per_vehicle=len(provenance['raw_sha256']),
        diagnostics=True, spool_copy_mode=os.environ.get("WEBOTS_LOAD_CLONE_SPOOL", "0"),
        validation_runs_after_uploads=True, vehicle_owner_threads=os.environ.get("WEBOTS_LOAD_OWNER_THREADS", "0"),
        gateway_worker_poll_interval_ms=int(os.environ.get('WEBOTS_LOAD_WORKER_POLL_MS', '500')),
        gateway_worker_metrics=os.environ.get('WEBOTS_LOAD_WORKER_METRICS', '0'),
        comparison_baseline=os.environ.get('WEBOTS_LOAD_BASELINE_RUN'),
        https_proxy_memory_mib=int(os.environ.get('WEBOTS_LOAD_TLS_MEMORY_MIB','64')),
        bytes_per_vehicle=provenance['raw_bytes'], part_bytes=PART_BYTES, vehicle_rate_limit_Bps=RATE_BYTES,
        aggregate_configured_upload_cap_Bps=count*RATE_BYTES, signal_replay_speed=1,
        signal_phase_stagger_ms=50, warmup='one actual smallest MCAP through the same Gateway/S3/Kafka/Flink processes',
        predictions={'all_uploads_completed_within_s':240, 'signal_batch_ack_p95_below_ms':2000},
        correctness={'all_objects_sha256_match':True, 'all_source_signals_durable':True,
                     'unacked_signals':0, 'missing_segments':0, 'dlq':0, 'failed_checkpoints':0},
        falsifiers={'max_signal_schedule_lag_ms_above':1000, 'resource_sampler_errors':True,
                    'fewer_started_vehicles_than_requested':True, 'source_changed':True,
                    'mqtt_owner_tick_gap_ms_above':1000},
        expected_bottleneck='Per-vehicle 4 MiB/s pacing first; at higher concurrency shared host CPU/TLS and two Gateway verification workers',
        limitations=['single Mac: generator and Docker VM share physical hardware',
                     'one finite recorded scene shared by all vehicles',
                     'closed per-vehicle upload workers; not an open arrival-rate or maximum capacity test',
                     'warmup primes this path, does not prove JVM steady-state compilation'],
        sealed_at=datetime.now(timezone.utc).isoformat())
    wire=json.dumps(plan, sort_keys=True, separators=(',', ':')).encode()
    with (directory/'sealed-plan.json').open('x') as f:
        json.dump(dict(plan=plan, sha256=hashlib.sha256(wire).hexdigest()), f, indent=2)
    return plan


class MeasuredTransport(MqttClipTransport):
    def __init__(self, *args, events, vehicle, **kwargs):
        super().__init__(*args, **kwargs)
        self.events, self.vehicle = events, vehicle

    def control(self, method, path, body=None):
        started = time.monotonic()
        operation = 'create' if not path else ('status' if method == 'GET' else path.rsplit('/', 1)[-1])
        event = dict(vehicle=self.vehicle, kind='control', operation=operation, start=started)
        try:
            result = super().control(method, path, body)
            event.update(ok=True, state=result.get('state'), job_id=result.get('id'))
            return result
        except Exception as exc:
            event.update(ok=False, error=type(exc).__name__)
            raise
        finally:
            event['end'] = time.monotonic()
            self.events.append(event)

    def put(self, url, data):
        # No signed URL or query string is retained in evidence.
        event = dict(vehicle=self.vehicle, kind='put', bytes=len(data), start=time.monotonic())
        try:
            result = super().put(url, data)
            event['ok'] = True
            return result
        except Exception as exc:
            event.update(ok=False, error=type(exc).__name__)
            raise
        finally:
            event['end'] = time.monotonic()
            self.events.append(event)


class FleetRawLoad:
    def __init__(self, *, services, capture, broker, evidence_dir, report, ch_port, container_names):
        self.services, self.broker, self.evidence = services, broker, evidence_dir
        self.report = report['fleet_load'] = dict(passed=False, clients={}, preflight={}, measurements={})
        self.source = json.loads((capture/'result.json').read_text())
        self.sources = []
        for item in self.source['raw_files']:
            path=Path(item).resolve()
            assert path.is_relative_to(capture.resolve())
            self.sources.append(dict(path=path, sha256=file_sha256(path), **inspect_capture(path, validate=True)))
        self.clients, self.events, self.acks, self.sent = {}, [], [], {}
        plan = report['load_plan']
        assert {f['path'].name: f['sha256'] for f in self.sources} == plan['source']['raw_sha256']
        self.bytes_per_vehicle = sum(f['path'].stat().st_size for f in self.sources)
        assert self.bytes_per_vehicle == plan['bytes_per_vehicle'] > 0
        self._closed = False
        self.ch_port, self.container_names = ch_port, container_names + services.containers
        self.resources = ExitStack()
        self.samples, self.sample_errors, self.visibility = [], [], {}
        self.stop = threading.Event()
        self.sampler = None
        self.started = self.finished = None
        self.last_progress = 0
        self.tick_gaps = []
        self.last_tick = None
        self.jobs = {}

    def _client(self, vehicle, store, connection, source_files):
        if shutil.disk_usage(ROOT).free < 2 * 1024**3:
            raise RuntimeError('insufficient host space for another staging copy')
        raw = RawStore(store, self.services.work / ('spool-' + vehicle))
        files=[]
        for source in source_files:
            fid, destination=raw.begin_file(source['start_us'], source['metadata'])
            if os.environ.get('WEBOTS_LOAD_CLONE_SPOOL') == '1':
                subprocess.run(['/bin/cp','-c',str(source['path']),str(destination)],check=True,timeout=30)
                assert source['path'].stat().st_ino != destination.stat().st_ino
            else:
                shutil.copyfile(source['path'], destination)
            raw.seal_file(fid, source['start_us'], source['end_us'], source['metadata'])
            files.append(dict(source, file_id=fid))
        selection=raw.request_clip('fleet-' + vehicle, min(f['start_us'] for f in files), max(f['end_us'] for f in files))
        assert len(selection['file_ids']) == len(files)
        transport=MeasuredTransport(connection, vehicle, vehicle=vehicle, events=self.events,
                                    object_ca=self.services.pki/'ca/ca.crt')
        uploader=ClipUploader(store, raw, transport)
        self.resources.callback(uploader.close)
        return dict(vehicle=vehicle, store=store, raw=raw, connection=connection, uploader=uploader,
                    files=files, complete={}, selection=selection)

    def warmup(self, vehicle):
        from tests.test_webots_pipeline_live import eventually, ch_rows
        store=self.resources.enter_context(TelemetryStore(self.evidence/'warmup.sqlite', vehicle))
        connection=connect(self.broker, vehicle, [f'fleet/v1/{vehicle}/clip/response'])
        self.resources.callback(connection.close)
        client=self._client(vehicle, store, connection, [min(self.sources, key=lambda f:f['path'].stat().st_size)])
        started=time.monotonic()
        client['uploader'].start()
        def ready():
            connection.drain(client['uploader'].transport.receive)
            states=[client['uploader'].status_for_file(f['file_id']) for f in client['files']]
            assert all(s['state'] not in ('FAILED','ABORTED') for s in states), states
            return all(s['state']=='COMPLETED' for s in states)
        eventually(ready, 60, 'actual clip warmup')
        eventually(lambda: ch_rows(f"SELECT count() AS n FROM fleet.segments WHERE vehicle_id='{vehicle}'", self.ch_port)[0]['n']==1,
                   30, 'warmup reference through Flink')
        self.report['warmup']=dict(vehicle=vehicle, seconds=time.monotonic()-started, gateway_pid=self.services.process.pid,
                                   completed_files=1, clickhouse_segments=1)
        client['uploader'].close()
        connection.close()
        self.events.clear()

    def attach(self, runtime):
        vehicle=runtime.store.vehicle_id
        client=self._client(vehicle, runtime.store, runtime.connection, self.sources)
        self.clients[vehicle]=client
        runtime.collector.raw_store=client['raw']
        runtime.collector.clip_uploader=client['uploader']
        original_publish=runtime.pump.publish
        def publish(topic, payload):
            batch=Batch.parse(payload, topic)
            self.sent.setdefault((vehicle, batch.batch_id), time.monotonic())
            return original_publish(topic, payload)
        runtime.pump.publish=publish
        original_receive=runtime.pump.receive
        def receive(topic, payload):
            result=original_receive(topic,payload)
            if result:
                ack=json.loads(payload)
                sent=self.sent.pop((vehicle,ack['batch_id']),None)
                if sent is not None:
                    self.acks.append(dict(vehicle=vehicle, batch_id=ack['batch_id'], start=sent, end=time.monotonic(),
                                          records=ack['last_seq']-ack['first_seq']+1))
            return result
        runtime.pump.receive=receive

    def preflight(self):
        from tests.test_webots_pipeline_live import http
        info=json.loads(run('docker','info','--format','{"memory":{{.MemTotal}},"cpus":{{.NCPU}}}'))
        states=[]
        for name in self.container_names:
            state=json.loads(run('docker','inspect',name,'--format',
                '{"name":{{json .Name}},"image":{{json .Image}},"state":{{json .State}},"memory_limit":{{.HostConfig.Memory}},"restarts":{{.RestartCount}}}'))
            assert state['state']['Running'] and not state['state']['OOMKilled']
            states.append(state)
        free_host=shutil.disk_usage(ROOT).free
        df=run('docker','exec',self.services.pg_name,'df','-Pk','/var/lib/postgresql/data')
        free_vm=int(df.splitlines()[-1].split()[3])*1024
        assert free_vm > len(self.clients)*self.bytes_per_vehicle*1.3 + 2*1024**3, df
        assert free_host > 4*1024**3
        pg=run('docker','exec',self.services.pg_name,'psql','-U','fleet','-d','fleetsentinel','-Atc',
               "SELECT current_setting('max_connections'),count(*) FROM pg_stat_activity")
        assert int(pg.split('|')[0])>=30
        assert http(f'http://127.0.0.1:{self.services.health}/actuator/health/readiness')['status']=='UP'
        assert self.services.process.pid==self.report['warmup']['gateway_pid'] and self.services.process.poll() is None
        self.report['preflight']=dict(status='PASS_LOCAL_GATE',docker=info,containers=states,
            host_free_bytes=free_host,docker_free_bytes=free_vm,postgres_max_connections_and_current=pg,
            gateway_hikari_max_pool=12,gateway_verification_workers=2,
            generator_shares_physical_host=True,prometheus='not used; raw Docker samples and Flink REST counters',
            checked_at=datetime.now(timezone.utc).isoformat())
        baseline=os.environ.get('WEBOTS_LOAD_BASELINE_RUN')
        if baseline:
            assert len(baseline)==12 and all(c in '0123456789abcdef' for c in baseline)
            previous=json.loads((self.evidence.parent/baseline/'preflight.json').read_text())
            fingerprint=lambda rows: sorted((s['image'],s['memory_limit'] if 'fleet-webots-https-' not in s['name'] else 0) for s in rows)
            assert previous['docker']==info
            assert fingerprint(previous['containers'])==fingerprint(states)
            old_plan=json.loads((self.evidence.parent/baseline/'sealed-plan.json').read_text())['plan']
            new_plan=json.loads((self.evidence/'sealed-plan.json').read_text())['plan']
            for key in ('vehicles','source','bytes_per_vehicle','part_bytes','vehicle_rate_limit_Bps',
                        'signal_replay_speed','signal_phase_stagger_ms','spool_copy_mode','vehicle_owner_threads'):
                assert old_plan[key]==new_plan[key], key
            declared_tls=new_plan['https_proxy_memory_mib']*1024**2
            assert next(s['memory_limit'] for s in states if 'fleet-webots-https-' in s['name'])==declared_tls
            assert old_plan.get('gateway_worker_poll_interval_ms',500)==new_plan['gateway_worker_poll_interval_ms']
            old_result=json.loads((self.evidence.parent/baseline/'result.json').read_text())
            old_clip=old_result['raw_services']
            assert old_clip['gateway_jar_sha256']==self.services.jar_sha256
            self.report['preflight']['comparison']=dict(baseline=baseline,
                matched='images, non-HTTPS memory limits, Docker capacity, source, pacing, worker polling and Gateway jar',
                https_memory_mib_before=old_plan.get('https_proxy_memory_mib',64),
                https_memory_mib_after=new_plan['https_proxy_memory_mib'],
                runner_hashes_identical=old_plan.get('runner_sha256')==new_plan['runner_sha256'])
        (self.evidence/'preflight.json').write_text(json.dumps(self.report['preflight'],indent=2))

    def _sample(self):
        from tests.test_webots_pipeline_live import ch_rows, http
        watermarks={v:-1 for v in self.clients}
        while not self.stop.is_set():
            try:
                conditions=' OR '.join(f"(vehicle_id='{v}' AND seq>{n})" for v,n in watermarks.items())
                rows=ch_rows('SELECT vehicle_id,seq,toUnixTimestamp64Micro(sensor_time) AS ts FROM fleet.signals WHERE '+conditions,self.ch_port)
                now_us=time.time_ns()//1000
                for row in rows:
                    key=(row['vehicle_id'],int(row['seq']))
                    self.visibility.setdefault(key,max(0,(now_us-int(row['ts']))/1000))
                    watermarks[key[0]]=max(watermarks[key[0]],key[1])
                stats=run('docker','stats','--no-stream','--format','{{json .}}',*self.container_names)
                gateway={}
                for metric in ('jvm.memory.used','process.cpu.usage','hikaricp.connections.active',
                               'hikaricp.connections.pending','clip.mqtt.queue.size','clip.mqtt.active',
                               'clip.mqtt.rejected','clip.mqtt.handler.duration','clip.mqtt.reply.duration'):
                    gateway[metric]=http(f'http://127.0.0.1:{self.services.health}/actuator/metrics/{metric}')['measurements']
                if os.environ.get('WEBOTS_LOAD_WORKER_METRICS') == '1':
                    gateway['clip.worker.active']=http(f'http://127.0.0.1:{self.services.health}/actuator/metrics/clip.worker.active')['measurements']
                    for state in ('CREATING', 'VERIFYING', 'STORED'):
                        gateway['clip.worker.duration.'+state]=http(f'http://127.0.0.1:{self.services.health}/actuator/metrics/clip.worker.duration?tag=state:{state}')['measurements']
                sql = "SELECT json_agg(row_to_json(s)) FROM (SELECT state,count(*) AS jobs,count(*) FILTER (WHERE lease_until>now()) AS leased,extract(epoch from now()-min(updated_at)) AS oldest_state_s FROM clip_upload_jobs GROUP BY state) s"
                pg_states=json.loads(run('docker','exec',self.services.pg_name,'psql','-U','fleet','-d','fleetsentinel','-Atc',sql))
                pipeline={}
                for role,job in self.jobs.items():
                    status=http(f'http://localhost:8081/jobs/{job}')
                    pipeline[role]=dict(state=status['state'],vertices=[dict(name=v['name'],status=v['status'],metrics=v['metrics']) for v in status['vertices']])
                self.samples.append(dict(elapsed_s=time.monotonic()-self.started,
                    postgres_states=pg_states,pipeline=pipeline,
                    local_upload_states=dict(sum((Counter(c['uploader'].diagnostics()) for c in self.clients.values()),Counter())),
                    docker=[json.loads(line) for line in stats.splitlines()],gateway=gateway,
                    generator_cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
                    generator_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    completed_files=sum(len(c['complete']) for c in self.clients.values())))
                with (self.evidence/'resource-samples.jsonl').open('a') as output:
                    output.write(json.dumps(self.samples[-1])+'\n')
            except Exception as exc:
                self.sample_errors.append(type(exc).__name__+': '+str(exc))
            self.stop.wait(2)

    def start(self):
        self.preflight()
        self.started=time.monotonic()
        self.report['measurement_started_at']=datetime.now(timezone.utc).isoformat()
        for client in self.clients.values():
            client['uploader'].start()
        self.sampler=threading.Thread(target=self._sample,name='load-observer',daemon=True)
        self.sampler.start()

    def tick(self):
        now=time.monotonic()
        if self.last_tick is not None: self.tick_gaps.append((now-self.last_tick)*1000)
        self.last_tick=now
        assert self.services.process.poll() is None, 'Gateway exited'
        for vehicle,client in self.clients.items():
            for f in client['files']:
                state=client['uploader'].status_for_file(f['file_id'])
                assert state['state'] not in ('FAILED','ABORTED'), (vehicle,state)
                if state['state']=='COMPLETED':
                    client['complete'].setdefault(f['file_id'],time.monotonic())
        if time.monotonic()-self.last_progress>15:
            print('FLEET_UPLOAD='+json.dumps(dict(vehicles=len(self.clients),elapsed_s=time.monotonic()-self.started,states=dict(sum((Counter(c['uploader'].diagnostics()) for c in self.clients.values()),Counter())))),flush=True)
            self.last_progress=time.monotonic()
        done=all(len(c['complete'])==len(c['files']) for c in self.clients.values())
        if done and self.finished is None:
            self.finished=max(t for c in self.clients.values() for t in c['complete'].values())
        return done

    def verify(self, messages, feeds, selected_count):
        from tests.test_webots_pipeline_live import ch_rows
        assert self.finished is not None
        sealed=json.loads((self.evidence/'sealed-plan.json').read_text())
        wire=json.dumps(sealed['plan'],sort_keys=True,separators=(',', ':')).encode()
        assert hashlib.sha256(wire).hexdigest()==sealed['sha256']
        assert sealed['plan']['sealed_at'] < self.report['measurement_started_at']
        # Object download/audit is deliberately outside the timed upload window.
        self.stop.set()
        self.sampler.join(timeout=15)
        assert not self.sampler.is_alive()
        audit_counts=Counter()
        for vehicle,client in self.clients.items():
            folder=self.evidence/vehicle
            print('AUDIT_VEHICLE='+vehicle,flush=True)
            folder.mkdir(exist_ok=True)
            out=dict(files=[],passed=False,cleanup_errors=[])
            self.report['clients'][vehicle]=out
            assert not client['raw'].pending_files()
            assert client['store'].db.execute('SELECT count(*) FROM raw_selections WHERE pinned=1').fetchone()[0]==0
            sensors,targets=Counter(),Counter()
            for f in client['files']:
                receipt=json.loads(client['store'].db.execute('SELECT receipt FROM raw_files WHERE id=?',(f['file_id'],)).fetchone()[0])
                url=urlsplit(receipt['blob_uri'])
                assert 'vehicle_id='+vehicle+'/' in url.path
                destination=self.services.work/(f['file_id']+'.download.mcap')
                reader=boto3.client('s3',endpoint_url=f'https://localhost:{self.services.tls}',region_name='us-east-1',
                    aws_access_key_id='admin',aws_secret_access_key='password',verify=str(self.services.pki/'ca/ca.crt'),
                    config=Config(signature_version='s3v4',s3={'addressing_style':'path'}))
                response=reader.get_object(Bucket=url.netloc,Key=url.path.lstrip('/'))
                with response['Body'] as body, destination.open('wb') as fp:
                    shutil.copyfileobj(body,fp)
                assert file_sha256(destination)==receipt['sha256']==f['sha256']==file_sha256(f['path'])
                assert destination.stat().st_size==receipt['size_bytes']==f['path'].stat().st_size
                decoded=inspect_capture(destination,validate=True)
                assert decoded['metadata']==f['metadata']
                assert (decoded['start_us'],decoded['end_us'])==(f['start_us'],f['end_us'])
                sensors.update(decoded['sensor_counts']); targets.update(decoded['radar_targets'])
                parts=json.loads(client['store'].db.execute('SELECT parts FROM clip_uploads WHERE file_id=?',(f['file_id'],)).fetchone()[0])
                out['files'].append(dict(source=f['path'].name,file_id=f['file_id'],receipt=receipt,sha256=f['sha256'],
                    size_bytes=receipt['size_bytes'],part_count=len(parts),metadata=f['metadata'],start_us=f['start_us'],end_us=f['end_us']))
                assert len(parts)==math.ceil(receipt['size_bytes']/PART_BYTES)
                destination.unlink()
            assert dict(sensors)==self.source['sensor_counts'] and dict(targets)==self.source['radar_targets']
            out.update(sensor_counts=dict(sensors),radar_targets=dict(targets),unpinned_files=len(client['files']))
            audit_counts.update(sensors)
            validate_references(out,messages,self.ch_port,vehicle,folder)
        sql="SELECT json_agg(row_to_json(v)) FROM (SELECT j.vehicle_id,j.id,j.state,j.actual_sha256,j.actual_size_bytes,o.published_at IS NOT NULL AS kafka_acked FROM clip_upload_jobs j JOIN clip_upload_outbox o ON o.job_id=j.id) v"
        server=json.loads(run('docker','exec',self.services.pg_name,'psql','-U','fleet','-d','fleetsentinel','-Atc',sql))
        measured=[row for row in server if row['vehicle_id'] in self.clients]
        expected={f['receipt']['id']:f for out in self.report['clients'].values() for f in out['files']}
        assert len(measured)==len(expected)
        for row in measured:
            assert row['state']=='COMPLETED' and row['kafka_acked']
            assert row['actual_sha256']==expected[row['id']]['sha256']
            assert row['actual_size_bytes']==expected[row['id']]['size_bytes']
        assert not self.services.s3.list_multipart_uploads(Bucket='fleet-raw').get('Uploads')
        assert len(self.services.s3.list_objects_v2(Bucket='fleet-raw').get('Contents',[]))==len(expected)+1
        puts=[e for e in self.events if e['kind']=='put' and e['ok']]
        edges=sorted([(e['start'],1,e['vehicle']) for e in puts]+[(e['end'],-1,e['vehicle']) for e in puts])
        active=set(); peak=0
        for _,delta,vehicle in edges:
            if delta==1: active.add(vehicle)
            else: active.remove(vehicle)
            peak=max(peak,len(active))
        total=sum(f['size_bytes'] for f in expected.values())
        duration=self.finished-self.started
        assert sum(e['bytes'] for e in puts)>=total
        lag=max(feed.max_lag_us/1000 for feed in feeds)
        ack=distribution([(e['end']-e['start'])*1000 for e in self.acks])
        visibility=distribution(list(self.visibility.values()))
        checks=dict(all_uploads_within_240s=duration<=240,
                    signal_ack_p95_below_2000ms=bool(ack['count']) and ack['p95']<2000)
        invalid=[]
        if not ack['count']: invalid.append('no_signal_ack_samples')
        if lag>1000: invalid.append('generator_schedule_lag_above_1000ms')
        owner_gaps = self.owner_gaps if os.environ.get('WEBOTS_LOAD_OWNER_THREADS') == '1' else self.tick_gaps
        if max(owner_gaps,default=0)>1000:
            invalid.append('mqtt_owner_tick_gap_above_1000ms')
        if self.sample_errors: invalid.append('resource_sampler_errors')
        # All clients must offer work. A low PUT overlap with all clients active
        # can itself be server backpressure, not a load-generator failure.
        started_vehicles={e['vehicle'] for e in self.events}
        if len(started_vehicles)<len(self.clients): invalid.append('target_clients_not_started')
        if len(self.visibility)!=selected_count: invalid.append('incomplete_signal_visibility_samples')
        self.report['measurements']=dict(control_latency_ms={op:distribution([(e['end']-e['start'])*1000 for e in self.events if e['kind']=='control' and e['operation']==op]) for op in ('create','status','part-urls','complete')},
            put_elapsed_ms=distribution([(e['end']-e['start'])*1000 for e in puts]),
            owner_tick_gap_ms=distribution(owner_gaps),supervisor_tick_gap_ms=distribution(self.tick_gaps),duration_s=duration,vehicles=len(self.clients),files=len(expected),bytes=total,
            payload_MiB_per_s=total/duration/1024**2,configured_cap_MiB_per_s=len(self.clients)*RATE_BYTES/1024**2,
            peak_concurrent_PUT_vehicles=peak,https_puts=len(puts),failed_transport_calls=sum(not e['ok'] for e in self.events),
            signal_batch_application_ack_ms=ack,signal_to_clickhouse_observed_upper_bound_ms=visibility,
            max_signal_schedule_lag_ms=lag,all_files_completion_s=distribution([t-self.started for c in self.clients.values() for t in c['complete'].values()]),
            per_vehicle_completion_s={v:max(c['complete'].values())-self.started for v,c in self.clients.items()},
            sensor_counts=dict(audit_counts),prediction_checks=checks,invalid_reasons=invalid,
            verdict='INVALID' if invalid else ('CONFIRMED' if all(checks.values()) else 'REFUTED'))
        self.report.update(passed=not invalid,server_receipts=measured,sample_errors=self.sample_errors)
        (self.evidence/'load-events.json').write_text(json.dumps(dict(transport=self.events,acks=self.acks),indent=2))
        (self.evidence/'resource-samples.json').write_text(json.dumps(self.samples,indent=2))
        (self.evidence/'fleet-load.json').write_text(json.dumps(self.report,indent=2))
        print('FLEET_MEASUREMENTS='+json.dumps(self.report['measurements']),flush=True)
        return not invalid

    def close(self):
        if self._closed:
            return
        self._closed = True
        self.stop.set()
        if self.sampler:
            self.sampler.join(timeout=15)
        self.resources.close()
        # Preserve incomplete-run observations, too.
        self.report['sample_errors']=self.sample_errors
        try:
            self.report['last_upload_states']={v:c['uploader'].diagnostics() for v,c in self.clients.items()}
        except Exception as exc:
            self.report['close_diagnostics_error']=type(exc).__name__
        (self.evidence/'load-events.json').write_text(json.dumps(dict(transport=self.events,acks=self.acks),indent=2))
        (self.evidence/'resource-samples.json').write_text(json.dumps(self.samples,indent=2))
        (self.evidence/'fleet-load.json').write_text(json.dumps(self.report,indent=2))
