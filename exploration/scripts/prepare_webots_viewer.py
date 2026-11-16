"""Publish a completed Webots capture to the local Rerun frontend."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from mcap.reader import make_reader

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,default=Path('data/webots-edge'))
    parser.add_argument('--out',type=Path,default=Path('frontend/public/rrd/webots'))
    args=parser.parse_args()
    state=args.state_dir.resolve()
    result=json.loads((state/'result.json').read_text())
    if not result['complete'] or result['source']!='webots':
        parser.error('a completed Webots capture is required')
    out=args.out.resolve()/result['run_id']
    out.mkdir(parents=True,exist_ok=True)
    segments=[]
    for filename in result['raw_files']:
        source=Path(filename).resolve()
        if not source.is_relative_to(state) or source.suffix!='.mcap':
            parser.error('MCAP must belong to this capture directory')
        with source.open('rb') as stream:
            first=next(make_reader(stream).iter_messages(log_time_order=False))[2].log_time
        target=out/(source.stem+'.rrd')
        subprocess.run([sys.executable,str(Path(__file__).with_name('replay_rerun.py')),str(source),'--out',str(target)],check=True)
        segments.append(dict(file=result['run_id']+'/'+target.name,start_us=first//1000))
    segments.sort(key=lambda item:item['start_us'])
    manifest={k:result[k] for k in ('run_id','source','profile','counts','sensor_counts','simulation_seconds','capture_wall_seconds','realtime_factor')}
    manifest['segments']=segments
    destination=args.out/'manifest.json'
    temporary=destination.with_suffix('.tmp')
    temporary.write_text(json.dumps(manifest,indent=2))
    temporary.replace(destination)
    print(destination)
if __name__=='__main__':
    main()
