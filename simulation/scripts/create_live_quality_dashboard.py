"""Provision reproducible Grafana panels; all values come from live Prometheus."""
import json
import copy
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
destination = ROOT/'infra/observability/live-quality-dashboards'
destination.mkdir(parents=True, exist_ok=True)
source = {'type':'prometheus','uid':'live-prometheus'}


def target(expression, legend, index):
    return dict(expr=expression, legendFormat=legend, refId=chr(65+index), datasource=source)


panels=[]
def panel(title, queries, unit, position, height=6, thresholds=None):
    index=len(panels)+1
    fields=dict(unit=unit, custom=dict(drawStyle='line',lineInterpolation='linear',lineWidth=1,
        fillOpacity=5,showPoints='never',spanNulls=False,axisPlacement='auto'))
    if thresholds:
        fields['thresholds']=dict(mode='absolute',steps=[{'color':'green','value':None},{'color':'red','value':thresholds}])
        fields['custom']['thresholdsStyle']={'mode':'line'}
    panels.append(dict(id=index,type='timeseries',title=title,datasource=source,
        gridPos=dict(x=position[0],y=position[1],w=position[2],h=height),
        targets=[target(e,l,i) for i,(e,l) in enumerate(queries)],
        fieldConfig=dict(defaults=fields,overrides=[]),
        options=dict(tooltip={'mode':'multi'},legend={'displayMode':'list','placement':'bottom'})))

selector='{run=~"$run"}'
metric=lambda name:'fleet_live_'+name+selector
panel('Network condition',[(metric('phase'),'link')],'short',(0,0,24),3)
panels[0].update(type='state-timeline', options=dict(showValue='always',alignValue='center',
    mergeValues=True,rowHeight=.9,legend={'showLegend':False},tooltip={'mode':'single'}))
panels[0]['fieldConfig']['defaults'] = dict(color={'mode':'palette-classic'},
    custom={'lineWidth':0,'fillOpacity':80,'spanNulls':False},
    mappings=[dict(type='value',options={
        '0':{'text':'Setup','color':'gray'},'1':{'text':'Baseline','color':'green'},
        '2':{'text':'700 kbit/s · 50 ± 10 ms · 1% loss','color':'orange'},
        '3':{'text':'Restored','color':'blue'}})])
panel('Displayed-frame age',[(metric('picture_age_seconds'),'{{viewer}}')],'s',(0,3,12),thresholds=1)
panel('Decoded frames per second',[(metric('decode_fps'),'{{viewer}}')],'fps',(12,3,12))
panel('RTP send rate (3s mean) and encoder target',[('rate('+metric('outbound_bytes_total')+'[3s])*8','{{camera}} actual RTP'),(metric('encoder_bitrate_bps'),'{{camera}} target')],'bps',(0,9,12))
panel('Received RTP payload rate',[(metric('receive_bps'),'{{viewer}}')],'bps',(12,9,12))
panel('Sender RTT',[(metric('rtcp_rtt_ms'),'{{camera}}')],'ms',(0,15,12))
panel('Sender packet loss fraction',[(metric('rtcp_fraction_lost'),'{{camera}}')],'percentunit',(12,15,12))
panel('CPU · 100% = one core',[(metric('cpu_percent'),'{{component}}')],'percent',(0,21,12))
panel('Process RSS / media container working set',[(metric('rss_bytes'),'{{component}}')],'bytes',(12,21,12))
panel('Encode / decode / jitter buffer per frame',[('rate('+metric('encode_seconds_total')+'[3s])/rate('+metric('encode_calls_total')+'[3s])*1000','{{camera}} encode'),(metric('decode_ms'),'{{viewer}} decode'),(metric('jitter_buffer_ms'),'{{viewer}} jitter buffer')],'ms',(0,27,12))
panel('Frame width',[(metric('receiver_frameWidth'),'{{viewer}}')],'short',(12,27,12))
panel('Receiver connection generation',[(metric('peer'),'{{viewer}}')],'short',(0,33,12))
panel('Shaping queue length / drops',[(metric('qdisc_qlen'),'queued packets'),(metric('qdisc_drops'),'dropped packets')],'short',(12,33,12))
panel('Shaped link departure rate (3s)',[('rate('+metric('qdisc_bytes')+'[3s])*8','link bytes incl. headers'),(metric('network_limit_bps'),'configured limit')],'bps',(0,39,12))
panel('Receiver jitter',[(metric('receiver_jitter'),'{{viewer}}')],'s',(12,39,12))
dashboard=dict(uid='fleet-live-quality',title='Vehicle streaming quality',schemaVersion=41,version=1,
    timezone='browser',refresh='5s',tags=['streaming','validation'],panels=panels[:7],
    time=dict(**{'from':'now-15m','to':'now'}),
    templating=dict(list=[dict(name='run',label='Run',type='query',datasource=source,
        query='label_values(fleet_live_phase, run)',refresh=1,multi=False,includeAll=False)]))
(destination/'live-quality.json').write_text(json.dumps(dashboard,indent=2))
diagnostics=copy.deepcopy(dashboard)
diagnostics.update(uid='fleet-live-diagnostics',title='Streaming resources and transport')
diagnostics['panels']=[copy.deepcopy(panels[0])]+copy.deepcopy(panels[7:])
for index,p in enumerate(diagnostics['panels'][1:]):
    p['gridPos']=dict(x=(index%2)*12,y=3+(index//2)*6,w=12,h=6)
(destination/'live-diagnostics.json').write_text(json.dumps(diagnostics,indent=2))
print(destination/'live-quality.json')

# Reader fanout has its own counters: never infer actual traffic from desired sessions.
panels.clear()
fanout_metric = lambda name: 'fleet_fanout_' + name + selector
panel('Viewers and vehicle publishers', [(fanout_metric('viewers'), 'viewers'),
    (fanout_metric('publishers'), 'vehicle publishers')], 'short', (0,0,24), 4)
panel('Vehicle actual RTP send / encoder target', [
    ('rate('+fanout_metric('edge_bytes_total')+'[5s])*8', 'vehicle actual RTP'),
    (fanout_metric('target_bps'), 'encoder target')], 'bps', (0,4,12), 7)
panel('MediaMTX ingress / egress', [
    ('rate('+fanout_metric('relay_in_bytes_total')+'[5s])*8', 'from vehicle'),
    ('rate('+fanout_metric('relay_out_bytes_total')+'[5s])*8', 'to viewers')], 'bps', (12,4,12), 7)
fanout = copy.deepcopy(dashboard)
fanout.update(uid='fleet-live-fanout', title='Camera stream sharing', panels=panels)
fanout['templating']['list'][0]['query'] = 'label_values(fleet_fanout_viewers, run)'
(destination/'live-fanout.json').write_text(json.dumps(fanout, indent=2))

recovery = copy.deepcopy(dashboard)
recovery.update(uid='fleet-live-recovery', title='Playback recovery')
by_title = {p['title']:p for p in dashboard['panels'] + diagnostics['panels']}
recovery['panels'] = [copy.deepcopy(by_title[t]) for t in [
    'Network condition', 'Displayed-frame age', 'Received RTP payload rate',
    'Encode / decode / jitter buffer per frame', 'Receiver connection generation',
    'Sender RTT', 'Shaping queue length / drops']]
for index,p in enumerate(recovery['panels'][1:]):
    p['gridPos'] = dict(x=(index%2)*12,y=3+(index//2)*6,w=12,h=6)
(destination/'live-recovery.json').write_text(json.dumps(recovery, indent=2))
