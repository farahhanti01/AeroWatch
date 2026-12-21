"""Create an independent Power BI overview from validated Gold data.
The calculated tables contain only factual, aggregated snapshot rows.
"""
import csv
import json
from collections import Counter
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data/delta/exports'
OUT = ROOT / 'powerbi/dashboard_snapshot'
REPORT = OUT / 'AeroWatch Dashboard.Report'
MODEL = OUT / 'AeroWatch Dashboard.SemanticModel'
SCHEMA = 'https://developer.microsoft.com/json-schemas/fabric/'

def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')

def load(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))

def dax_literal(value):
    return '"' + value.replace('"', '""') + '"' if isinstance(value, str) else str(value)

def table(name, columns, rows, measures=()):
    fields = ', '.join(dax_literal(col) + ', ' + kind for col, kind in columns)
    data = ',\n'.join('{' + ', '.join(dax_literal(v) for v in row) + '}' for row in rows)
    expression = f'DATATABLE({fields}, {{\n{data}\n}})'
    return {
        'name': name, 'lineageTag': str(uuid4()),
        'columns': [{'type':'calculatedTableColumn','name':c,'dataType':'string' if k=='STRING' else 'int64',
                     'sourceColumn':'['+c+']','summarizeBy':'none','lineageTag':str(uuid4())} for c,k in columns],
        'measures': [{'name':n,'expression':e,'formatString':'#,0','lineageTag':str(uuid4())} for n,e in measures],
        'partitions':[{'name':name,'mode':'import','source':{'type':'calculated','expression':expression}}]
    }

manifest=load(DATA/'bi/cube_manifest.json')
catalog=load(DATA/'operations/catalog.json')
observations=load(DATA/'operations/positions.json')
alerts=load(DATA/'operations/alerts.json')
manifest_bi=load(DATA/'bi/manifest.json')
days=Counter()
sources=Counter()
regions=Counter()
aircraft=set()
with (DATA/'bi/fact_flight_observation.csv').open(encoding='utf-8',newline='') as f:
    for row in csv.DictReader(f):
        days[row['position_at'][:10]]+=1
        sources[row['source']]+=1
        regions[row['region_id']]+=1
        aircraft.add(row['icao24'])
assert sum(days.values())==manifest['baseline']['position_count']
assert len(aircraft)==manifest['baseline']['distinct_aircraft']
assert dict(sources)==manifest['source_counts']
metar=next(t['rows'] for t in catalog['tables'] if t['table']=='silver/metar')
metrics=[('Positions',sum(days.values())),('Appareils distincts',len(aircraft)),('Historique',sources['historique']),
         ('Streaming',sources['flux']),('Alertes Flink',len(alerts)),('METAR',metar),
         ('Aéroports',manifest_bi['dim_airport']['rows'])]
kpis=table('Indicateurs',[('Indicateur','STRING'),('Valeur','INTEGER')],metrics,
    [(n,f'CALCULATE(SUM(Indicateurs[Valeur]), Indicateurs[Indicateur] = {dax_literal(n)})') for n,_ in metrics])
daily=table('Trafic quotidien',[('Jour UTC','STRING'),('Positions','INTEGER')],sorted(days.items()),
            [('Positions par jour','SUM(\'Trafic quotidien\'[Positions])')])
geo=table('Trafic géographique',[('Région','STRING'),('Positions','INTEGER')],sorted(regions.items()),
          [('Positions par région','SUM(\'Trafic géographique\'[Positions])')])
tables=[kpis,daily,geo]
write(MODEL/'definition.pbism',{'version':'1.0','settings':{}})
write(MODEL/'model.bim',{'name':'AeroWatch Dashboard','compatibilityLevel':1600,'model':{
    'culture':'en-US','sourceQueryCulture':'en-US','defaultPowerBIDataSourceVersion':'powerBI_V3',
    'tables':tables,'annotations':[{'name':'__PBI_TimeIntelligenceEnabled','value':'0'}]}})
write(OUT/'AeroWatch Dashboard.pbip',{'$schema':SCHEMA+'pbip/pbipProperties/1.0.0/schema.json','version':'1.0','artifacts':[{'report':{'path':REPORT.name}}],'settings':{'enableAutoRecovery':True}})
write(REPORT/'definition.pbir',{'$schema':SCHEMA+'item/report/definitionProperties/2.0.0/schema.json','version':'4.0','datasetReference':{'byPath':{'path':'../'+MODEL.name}}})
definition=REPORT/'definition'
write(definition/'version.json',{'$schema':SCHEMA+'item/report/definition/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
write(definition/'report.json',{'$schema':SCHEMA+'item/report/definition/report/2.0.0/schema.json','themeCollection':{'baseTheme':{'name':'CY24SU06','reportVersionAtImport':'5.55','type':'SharedResources'}}})
page='ReportSection'+uuid4().hex[:20]
folder=definition/'pages'/page
write(folder/'page.json',{'$schema':SCHEMA+'item/report/definition/page/2.0.0/schema.json','name':page,'displayName':'Executive Overview | Snapshot Gold','displayOption':'FitToPage','width':1440,'height':900})
write(definition/'pages/pages.json',{'$schema':SCHEMA+'item/report/definition/pagesMetadata/1.0.0/schema.json','pageOrder':[page],'activePageName':page})
def field(t,c,measure=False):
    return {'field':{'Measure' if measure else 'Column':{'Expression':{'SourceRef':{'Entity':t}},'Property':c}},'queryRef':t+'.'+c,'nativeQueryRef':c}
def literal(v):return {'expr':{'Literal':{'Value':v}}}
def visual(label,kind,roles,x,y,w,h):
    name=uuid4().hex[:20]
    write(folder/'visuals'/name/'visual.json',{'$schema':SCHEMA+'item/report/definition/visualContainer/2.0.0/schema.json',
        'name':name,'position':{'x':x,'y':y,'z':0,'width':w,'height':h,'tabOrder':0},
        'visual':{'visualType':kind,'query':{'queryState':{k:{'projections':v} for k,v in roles.items()}},
        'visualContainerObjects':{'title':[{'properties':{'show':literal('true'),'text':literal("'"+label.replace("'","''")+"'")}}]},'drillFilterOtherVisuals':True}})
for i,(name,_) in enumerate(metrics):
    visual(name,'card',{'Values':[field('Indicateurs',name,True)]},20+i*201,20,194,140)
visual('Observations par jour UTC','lineChart',{'Category':[field('Trafic quotidien','Jour UTC')],'Y':[field('Trafic quotidien','Positions par jour',True)]},20,185,1400,325)
visual('Positions par cellule géographique','clusteredBarChart',{'Category':[field('Trafic géographique','Région')],'Y':[field('Trafic géographique','Positions par région',True)]},20,530,1400,350)
write(OUT/'snapshot_provenance.json',{'source':'Gold fact_flight_observation.csv and validated operations exports','latest_stream_utc':max(p['position_at'] for p in observations),'metrics':dict(metrics),'days':len(days),'regions':len(regions)})
print('Executive overview created:',OUT)
