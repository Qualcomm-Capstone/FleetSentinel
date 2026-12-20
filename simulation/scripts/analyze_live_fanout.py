"""Cross-check a completed reader-fanout run against the live Prometheus series."""
import argparse
import json
from pathlib import Path
import urllib.parse
import urllib.request


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('run')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2] / 'data/live-validation' / args.run
    report = json.loads((root / 'result.json').read_text())
    rows = [json.loads(line) for line in (root / 'fanout-samples.jsonl').read_text().splitlines()]
    assert report['passed'], 'integration checks did not complete'
    gap = max(b['time']-a['time'] for a,b in zip(rows, rows[1:]))
    assert gap < 2, f'fanout observation gap: {gap}'
    series = {}
    for metric in ['viewers', 'publishers', 'edge_bytes_total', 'relay_in_bytes_total',
                   'relay_out_bytes_total', 'target_bps']:
        query = urllib.parse.urlencode(dict(query=f'fleet_fanout_{metric}{{run="{args.run}"}}',
            start=rows[0]['time'], end=rows[-1]['time'], step=1))
        with urllib.request.urlopen('http://127.0.0.1:19090/api/v1/query_range?'+query, timeout=10) as response:
            result = json.load(response)['data']['result']
        assert len(result) == 1, (metric, result)
        assert len(result[0]['values']) >= int(rows[-1]['time']-rows[0]['time'])-2
        series[metric] = result[0]['values']
    assert {float(v) for _,v in series['publishers']} == {1}
    assert {float(v) for _,v in series['viewers']} == {1,2}
    output = dict(run=args.run, valid=True, max_sample_interval_seconds=gap,
        begin=rows[0]['time'], end=rows[-1]['time'],
        summary=report['fanout'], prometheus=series)
    (root / 'fanout-prometheus-evidence.json').write_text(json.dumps(output, indent=2))
    print(json.dumps({k:output[k] for k in ['run','valid','max_sample_interval_seconds','begin','end']}))


if __name__ == '__main__':
    main()
