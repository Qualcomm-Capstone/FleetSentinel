"""Aggregate every specified run, including SLO failures, from raw observations."""
import argparse
import hashlib
import json
from pathlib import Path
import statistics
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[2]


def stable_recovery(rows, phase):
    selected = [r for r in rows if r['phase']==phase]
    if not selected:
        return None
    begin = selected[0]['time']
    start = None
    for row in selected:
        good = all(b['picture_age_seconds'] is not None and 0<=b['picture_age_seconds']<=1
                   for b in row['browsers'].values())
        start = (row['time'] if start is None else start) if good else None
        if start is not None and row['time']-start>=5:
            return dict(window_start_seconds=start-begin, confirmed_seconds=row['time']-begin)
    return None


def longest_display_stall(rows, viewer):
    available = [i for i,r in enumerate(rows) if r['browsers'][viewer].get('picture_age_seconds') is not None]
    if not available:
        return None
    peak = max(available, key=lambda i: rows[i]['browsers'][viewer]['picture_age_seconds'])
    capture = rows[peak]['browsers'][viewer]['capture']
    start = peak
    while start > 0 and rows[start-1]['browsers'][viewer]['capture'] == capture:
        start -= 1
    window = rows[start:peak+1]
    camera = 'CAM_FRONT' if viewer == 'front' else 'CAM_BACK'
    def values(key):
        return [r['browsers'][viewer][key] for r in window if r['browsers'][viewer].get(key) is not None]
    senders = [r['senders'][camera] for r in window if camera in r['senders']]
    return dict(start=window[0]['time'], end=window[-1]['time'],
        peak_age_seconds=window[-1]['browsers'][viewer]['picture_age_seconds'],
        observation_seconds=window[-1]['time']-window[0]['time'],
        peer_generations=sorted(set(values('peer'))),
        samples_without_inbound=sum(not r['browsers'][viewer].get('inbound') for r in window),
        samples=len(window),
        sender_capture_advanced_seconds=(senders[-1]['capture_us']-senders[0]['capture_us'])/1e6,
        encode_ms_max=max((s['encode_ms'] for s in senders if s.get('encode_ms') is not None),default=None),
        decode_ms_max=max(values('decode_ms'),default=None))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('runs',nargs='+')
    parser.add_argument('--out',required=True)
    parser.add_argument('--prometheus-url',default='http://127.0.0.1:19090')
    args=parser.parse_args()
    results=[]
    for name in args.runs:
        directory=ROOT/'data/live-validation'/name
        report=json.loads((directory/'result.json').read_text())
        rows=[json.loads(line) for line in (directory/'quality-samples.jsonl').read_text().splitlines()]
        rows=[row for row in rows if row['phase'] in ('baseline','limited','recovery')]
        shape=json.loads((directory/'qdisc-limited.json').read_text())
        qdisc=next(x for x in shape if x['kind']=='netem')
        item=dict(run=name,passed_integration=report['passed'],first_ms=[report['first_a_ms'],report['first_b_ms']],
            raw_audit=report.get('original_scene_audit'),preflight=report['quality_preflight'],
            summary=report['quality'],qdisc=qdisc,
            limited_stable=stable_recovery(rows,'limited'),recovery_stable=stable_recovery(rows,'recovery'),
            begin=rows[0]['time'],end=rows[-1]['time'],resources={},
            raw_sha256=hashlib.sha256((directory/'quality-samples.jsonl').read_bytes()).hexdigest())
        item['display_stalls']={viewer:longest_display_stall(rows,viewer) for viewer in ('front','back')}
        for component in ['edge_harness','viewer_a','viewer_b','media']:
            observations={r['resources']['time']:r['resources'][component] for r in rows
                          if r['phase']!='setup' and component in r['resources']}
            values=list(observations.values())
            item['resources'][component]=dict(cpu_mean=statistics.mean(v['cpu_percent'] for v in values),
                cpu_peak=max(v['cpu_percent'] for v in values),memory_peak=max(v.get('rss_bytes',0) for v in values))
        item['network_path_verified']=qdisc.get('packets',0)>0
        queries={}
        for metric in ['sample_timestamp_seconds','phase','picture_age_seconds','decode_fps',
                       'outbound_bytes_total','receive_bps','encoder_bitrate_bps','cpu_percent','rss_bytes',
                       'rtcp_rtt_ms','rtcp_fraction_lost','qdisc_bytes']:
            params=urllib.parse.urlencode(dict(query='fleet_live_'+metric+'{run="'+name+'"}',
                start=rows[0]['time'],end=rows[-1]['time'],step=1))
            with urllib.request.urlopen(args.prometheus_url+'/api/v1/query_range?'+params,timeout=10) as response:
                queries[metric]=json.load(response)
        (directory/'prometheus-evidence.json').write_text(json.dumps(queries,indent=2))
        timestamps=queries['sample_timestamp_seconds']['data']['result']
        freshness=[float(t)-float(v) for series in timestamps for t,v in series['values']]
        expected=int(rows[-1]['time']-rows[0]['time'])
        item['prometheus']=dict(samples=len(freshness),expected_seconds=expected,
            max_observation_age_seconds=max(freshness,default=999),
            valid=len(freshness)>=expected-2 and max(freshness,default=999)<2)
        results.append(item)
    output=dict(runs=results,all_runs_included=args.runs,
        all_valid=all(r['summary']['valid'] and r['network_path_verified'] and r['prometheus']['valid'] for r in results),
        all_integration_passed=all(r['passed_integration'] for r in results),
        phase_slo_pass_counts={phase:sum(r['summary']['slo'][phase] for r in results)
                               for phase in ['baseline','limited','recovery']})
    Path(args.out).write_text(json.dumps(output,indent=2))
    print(json.dumps({k:v for k,v in output.items() if k!='runs'},indent=2))


if __name__=='__main__':
    main()
