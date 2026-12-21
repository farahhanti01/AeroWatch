import csv, json
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / 'data/delta/exports'
OUT = BASE / 'operations/web_index'
OUT.mkdir(parents=True, exist_ok=True)
def read_csv(name):
    with (BASE/'bi'/f'{name}.csv').open(encoding='utf-8', newline='') as f:
        yield from csv.DictReader(f)
def put(name, data):
    temp = OUT / (name + '.tmp')
    temp.write_text(json.dumps(data, ensure_ascii=False, separators=(',',':')), encoding='utf-8')
    temp.replace(OUT / name)

def main():
    tracks = defaultdict(list)
    days = defaultdict(set)
    for row in read_csv('fact_flight_observation'):
        point = {k:row[k] for k in ('observation_id','icao24','position_at','source','callsign')}
        for k in ('latitude','longitude','altitude_m','vitesse_m_s','cap_deg'):
            point[k] = float(row[k]) if row[k] else None
        point['position_time'] = int(row['position_time'])
        tracks[row['icao24']].append(point)
        days[row['position_at'][:10]].add(row['icao24'])
    aircraft = []
    for ident, rows in tracks.items():
        rows.sort(key=lambda p:p['position_time'])
        put(ident+'.json', rows)
        aircraft.append({'icao24':ident,'count':len(rows),'first':rows[0]['position_at'],'last':rows[-1]['position_at']})
    put('aircraft.json',sorted(aircraft,key=lambda a:(-a['count'],a['icao24'])))
    put('dates.json',{d:sorted(ids) for d,ids in sorted(days.items())})
    positions = json.loads((BASE/'operations/positions.json').read_text(encoding='utf-8'))
    ids = {str(p.get('airport_id')) for p in positions}
    put('airports.json',[r for r in read_csv('dim_airport') if r['airport_id'] in ids])
    put('hourly.json',list(read_csv('fact_air_traffic_hourly')))
    print(f'{len(tracks)} aircraft, {sum(len(v) for v in tracks.values())} positions, {len(days)} dates')
if __name__ == '__main__':
    main()
