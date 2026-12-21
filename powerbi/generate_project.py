import json, csv
from pathlib import Path
from collections import Counter
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[1]
BASE=ROOT/'data/delta/exports/bi'
OUT=ROOT/'powerbi'
NAME='AeroWatch'
MODEL=OUT/(NAME+'.SemanticModel')
REPORT=OUT/(NAME+'.Report')
SCHEMA='https://developer.microsoft.com/json-schemas/fabric/'
def put(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(data,indent=2,ensure_ascii=False),encoding='utf-8')
def read(name):
    return json.loads((BASE/name).read_text(encoding='utf-8'))
def tag():
    return str(uuid4())
manifest={k:v for k,v in read('manifest.json').items() if 'schema' in v}
manifest.update(read('cube_manifest.json')['tables'])
manifest['sprint3_metar']={'schema':[['station_id','string'],['observed_at','timestamp'],['latitude','double'],['longitude','double'],['temp_c','double'],['wind_speed_mps','double'],['wind_dir_degrees','double'],['visibility_m','double'],['flight_category','string'],['pressure_hpa','double'],['wx_string','string']]}
quality={}
for file in (BASE.parent/'quality').glob('*.json'):
    r=json.loads(file.read_text(encoding='utf-8'))
    if r['dataset'] not in quality or r['utc']>quality[r['dataset']]['utc']:quality[r['dataset']]=r
with (BASE/'sprint3_quality.csv').open('w',encoding='utf-8',newline='') as f:
    w=csv.writer(f);w.writerow(['dataset','utc','status','rows','checks','passed'])
    for r in quality.values():w.writerow([r['dataset'],r['utc'],r['status'],r['rows'],len(r['checks']),sum(c['success'] for c in r['checks'])])
manifest['sprint3_quality']={'schema':[['dataset','string'],['utc','timestamp'],['status','string'],['rows','bigint'],['checks','bigint'],['passed','bigint']]}
DAX={
 'Positions':('COUNTROWS(fact_flight_observation)','#,0'),
 'Appareils distincts':('DISTINCTCOUNT(fact_flight_observation[icao24])','#,0'),
 'Historique':('CALCULATE([Positions],fact_flight_observation[source]="historique")','#,0'),
 'Streaming':('CALCULATE([Positions],fact_flight_observation[source]="flux")','#,0'),
 'Vitesse moyenne m/s':('AVERAGE(fact_flight_observation[vitesse_m_s])','0.00'),
 'Positions météo':('COUNT(fact_flight_observation[weather_age_s])','#,0'),
 'Couverture météo':('DIVIDE([Positions météo],[Positions])','0.0%'),
 'Couverture météo flux':('DIVIDE(CALCULATE([Positions météo],fact_flight_observation[source]="flux"),[Streaming])','0.0%'),
 'Positions aéroport':('COUNT(fact_flight_observation[airport_id])','#,0'),
 'Alertes Flink':('CALCULATE(COUNTROWS(fact_flight_anomalies),fact_flight_anomalies[anomaly_type]="FLINK_SPEED")','#,0'),
 'Segments notés':('CALCULATE(COUNTROWS(fact_flight_anomalies),fact_flight_anomalies[anomaly_type]="ML_ATYPICALITY")','#,0'),
 'Score moyen':('AVERAGE(fact_flight_anomalies[score_atypicite])','0.000'),
 'Aéroports référencés':('COUNTROWS(dim_airport)','#,0'),
 'Rapports METAR':('COUNTROWS(sprint3_metar)','#,0'),
 'Contrôles qualité réussis':('SUM(sprint3_quality[passed])','#,0'),
 'Positions cube détaillé':('CALCULATE(SUM(air_traffic_cube[position_count]),air_traffic_cube[grouping_mask]=0)','#,0'),
 'Distincts cube cellule':('IF(HASONEVALUE(air_traffic_cube[grouping_mask]) && COUNTROWS(air_traffic_cube)=1,MAX(air_traffic_cube[distinct_aircraft]))','#,0'),
 'Positions fenêtre 5 min':('CALCULATE(SUM(fact_flink_windows[position_count]),fact_flink_windows[window_minutes]=5)','#,0')
}
type_map={'string':('string','type text'),'bigint':('int64','Int64.Type'),'int':('int64','Int64.Type'),'double':('double','type number'),'float':('double','type number'),'boolean':('boolean','type logical'),'timestamp':('dateTime','type datetime'),'date':('dateTime','type date')}
tables=[]
for name,metadata in manifest.items():
    cols=[]; conversions=[]; times=[]
    for field,spark_type in metadata['schema']:
        kind,m=type_map[spark_type]
        col={'name':field,'dataType':kind,'sourceColumn':field,'summarizeBy':'none','lineageTag':tag()}
        if spark_type=='date':col['formatString']='yyyy-MM-dd'
        if spark_type=='timestamp':col['formatString']='yyyy-MM-dd HH:mm:ss'
        if field in ['latitude','lat_cell']:col['dataCategory']='Latitude'
        if field in ['longitude','lon_cell']:col['dataCategory']='Longitude'
        cols.append(col)
        if spark_type=='timestamp':times.append('{"'+field+'", each if _ = null or _ = "" then null else DateTimeZone.RemoveZone(DateTimeZone.SwitchZone(DateTimeZone.FromText(_),0)), type datetime}')
        else:conversions.append('{"'+field+'", '+m+'}')
    file=str(BASE/(name+'.csv'))
    expr=['let',f'    Source = Csv.Document(File.Contents("{file}"),[Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),','    Headers = Table.PromoteHeaders(Source,[PromoteAllScalars=true]),','    Empty = Table.ReplaceValue(Headers,"",null,Replacer.ReplaceValue,Table.ColumnNames(Headers)),','    Types = Table.TransformColumnTypes(Empty,{'+', '.join(conversions)+'},"en-US")'+(',' if times else '')]
    if times:expr+=['    UTC = Table.TransformColumns(Types,{'+', '.join(times)+'})','in UTC']
    else:expr+=['in Types']
    table={'name':name,'lineageTag':tag(),'columns':cols,'partitions':[{'name':name,'mode':'import','source':{'type':'m','expression':expr}}],'annotations':[{'name':'PBI_ResultType','value':'Table'}]}
    if name=='fact_flight_observation':table['measures']=[{'name':n,'expression':e,'formatString':f,'lineageTag':tag()} for n,(e,f) in DAX.items()]
    if name=='dim_time':table['hierarchies']=[{'name':'Calendrier UTC','levels':[{'name':c,'ordinal':i,'column':c,'lineageTag':tag()} for i,c in enumerate(['year','month','date_utc','hour'])],'lineageTag':tag()}]
    tables.append(table)
rels=[]
for fact in ['fact_flight_observation','fact_flight_anomalies','fact_air_traffic_hourly']:
    for dim,col in [('dim_time','time_id'),('dim_region','region_id'),('dim_airport','airport_id'),('dim_aircraft','icao24')]:
        if col in dict(manifest[fact]['schema']):
            rels.append({'name':tag(),'fromTable':fact,'fromColumn':col,'toTable':dim,'toColumn':col,'fromCardinality':'many','toCardinality':'one','crossFilteringBehavior':'oneDirection','isActive':True})
put(MODEL/'definition.pbism',{'version':'1.0','settings':{}})
put(MODEL/'model.bim',{'name':'AeroWatch Decision Intelligence','compatibilityLevel':1600,'model':{'culture':'en-US','defaultPowerBIDataSourceVersion':'powerBI_V3','sourceQueryCulture':'en-US','dataAccessOptions':{'legacyRedirects':True,'returnErrorValuesAsNull':True},'tables':tables,'relationships':rels,'annotations':[{'name':'PBI_QueryOrder','value':json.dumps(list(manifest))},{'name':'__PBI_TimeIntelligenceEnabled','value':'0'}]}})
put(OUT/'AeroWatch.pbip',{'$schema':SCHEMA+'pbip/pbipProperties/1.0.0/schema.json','version':'1.0','artifacts':[{'report':{'path':NAME+'.Report'}}],'settings':{'enableAutoRecovery':True}})
put(REPORT/'definition.pbir',{'$schema':SCHEMA+'item/report/definitionProperties/2.0.0/schema.json','version':'4.0','datasetReference':{'byPath':{'path':'../'+NAME+'.SemanticModel'}}})
definition=REPORT/'definition'
put(definition/'version.json',{'$schema':SCHEMA+'item/report/definition/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
put(definition/'report.json',{'$schema':SCHEMA+'item/report/definition/report/2.0.0/schema.json','themeCollection':{'baseTheme':{'name':'CY24SU06','reportVersionAtImport':'5.55','type':'SharedResources'}}})
theme={'name':'AeroWatch Operations','dataColors':['#42C4E7','#65D6A6','#F1BB6E','#977AE8','#EF7886','#8DB8E5'],'background':'#0B1827','foreground':'#E6EEF7','tableAccent':'#42C4E7','visualStyles':{'*':{'*':{'title':[{'show':True,'fontColor':{'solid':{'color':'#E6EEF7'}}}],'background':[{'show':True,'color':{'solid':{'color':'#142739'}},'transparency':0}]}}}}
put(OUT/'AeroWatch-theme.json',theme)
def field(table,col,measure=False):
    return {'field':{'Measure' if measure else 'Column':{'Expression':{'SourceRef':{'Entity':table}},'Property':col}},'queryRef':table+'.'+col,'nativeQueryRef':col}
def measure(col):return field('fact_flight_observation',col,True)
def literal(value):return {'expr':{'Literal':{'Value':value}}}
def color(hex):return {'solid':{'color':literal("'"+hex+"'")}}
pages=[]
def page(title,visuals):
    name='ReportSection'+uuid4().hex[:20];pages.append(name)
    folder=definition/'pages'/name
    put(folder/'page.json',{'$schema':SCHEMA+'item/report/definition/page/2.0.0/schema.json','name':name,'displayName':title,'displayOption':'FitToPage','width':1440,'height':900})
    for i,(label,kind,role,xywh) in enumerate(visuals):
        visual_id=uuid4().hex[:20];x,y,w,h=xywh
        put(folder/'visuals'/visual_id/'visual.json',{'$schema':SCHEMA+'item/report/definition/visualContainer/2.0.0/schema.json','name':visual_id,'position':{'x':x,'y':y,'z':i*1000,'width':w,'height':h,'tabOrder':i*1000},'visual':{'visualType':kind,'query':{'queryState':{k:{'projections':v} for k,v in role.items()}},'visualContainerObjects':{'title':[{'properties':{'show':literal('true'),'text':literal("'"+label+"'")}}]},'drillFilterOtherVisuals':True}})
def card(name,x,y,w=265):return (name,'card',{'Values':[measure(name)]},(x,y,w,134))
def chart(name,kind,coltable,col,metric,x,y,w,h):return (name,kind,{'Category':[field(coltable,col)],'Y':[measure(metric)]},(x,y,w,h))
def table(name,fields,x,y,w,h):return (name,'tableEx',{'Values':fields},(x,y,w,h))
def slicer(name,table,col,x,y,w=250,h=104):return (name,'slicer',{'Values':[field(table,col)]},(x,y,w,h))
page('Executive Overview',[card(n,20+i*280,20) for i,n in enumerate(['Positions','Appareils distincts','Historique','Streaming','Alertes Flink'])]+[slicer('Date UTC','dim_time','date_utc',20,175),slicer('Source','fact_flight_observation','source',300,175),chart('Trafic par date','lineChart','dim_time','date_utc','Positions',20,300,920,560),chart('Trafic par source','clusteredColumnChart','fact_flight_observation','source','Positions',960,300,460,560)])
page('Geographic Intelligence',[card('Aéroports référencés',20,20),card('Positions aéroport',300,20),slicer('Région','dim_region','region_id',600,20),slicer('Pays','dim_airport','iso_country',900,20),chart('Positions par région','clusteredBarChart','dim_region','region_id','Positions',20,180,700,680),table('Références aéroport',[field('dim_airport','name'),field('dim_airport','iso_country'),measure('Positions'),measure('Appareils distincts')],740,180,680,680)])
page('Traffic Analytics et OLAP',[card('Positions cube détaillé',20,20),card('Distincts cube cellule',300,20),slicer('Niveau cube','air_traffic_cube','grouping_mask',600,20),slicer('Source cube','air_traffic_cube','source',900,20),table('Cellules cube',[field('air_traffic_cube',c) for c in ['grouping_mask','jour_utc','region_id','source','position_count','distinct_aircraft']],20,180,900,680),chart('Trafic horaire','lineChart','dim_time','hour_utc','Positions',940,180,480,680)])
page('Anomaly Intelligence',[card('Alertes Flink',20,20),card('Segments notés',300,20),card('Score moyen',580,20),slicer('Type','fact_flight_anomalies','anomaly_type',880,20),chart('Alertes par région','clusteredBarChart','dim_region','region_id','Alertes Flink',20,180,650,680),table('Événements',[field('fact_flight_anomalies',c) for c in ['icao24','anomaly_type','observed_speed_mps','threshold_mps','score_atypicite']],690,180,730,680)])
page('Weather & Data Quality',[card(n,20+i*280,20) for i,n in enumerate(['Rapports METAR','Positions météo','Couverture météo flux','Contrôles qualité réussis'])]+[slicer('Station','sprint3_metar','station_id',20,175),table('METAR Silver',[field('sprint3_metar',c) for c in ['station_id','observed_at','temp_c','wind_speed_mps','visibility_m','flight_category']],20,300,850,560),table('Great Expectations',[field('sprint3_quality',c) for c in ['dataset','status','rows','checks','passed']],890,180,530,680)])
put(definition/'pages/pages.json',{'$schema':SCHEMA+'item/report/definition/pagesMetadata/1.0.0/schema.json','pageOrder':pages,'activePageName':pages[0]})
(OUT/'measures.dax').write_text('\n\n'.join(n+' = '+e for n,(e,f) in DAX.items()),encoding='utf-8')
print(f'{len(tables)} tables, {len(rels)} relations, {len(DAX)} measures, {len(pages)} report pages')

