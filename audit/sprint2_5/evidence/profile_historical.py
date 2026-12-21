"""Read-only historical feature profiling from the verified Gold CSV, not training."""
import csv
import hashlib
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

path = Path("data/delta/exports/bi/fact_flight_observation.csv")
manifest = json.loads(Path("data/delta/exports/bi/manifest.json").read_text(encoding="utf-8"))
tracks = defaultdict(list)
sources = Counter()
aircraft = set()
hour_counts = defaultdict(set)
region_counts = defaultdict(set)
days = defaultdict(set)
regions = set()
with path.open(encoding="utf-8", newline="") as file:
    for row in csv.DictReader(file):
        sources[row["source"]] += 1
        aircraft.add(row["icao24"])
        hour_counts[row["time_id"]].add(row["icao24"])
        region_counts[row["region_id"]].add(row["icao24"])
        days[row["position_at"][:10]].add(row["icao24"])
        regions.add(row["region_id"])
        if row["source"] == "historique":
            tracks[row["icao24"]].append((int(row["position_time"]),float(row["latitude"]),float(row["longitude"])))

def utc(t):
    return datetime.fromtimestamp(t,timezone.utc).isoformat()

def segment(a,b):
    dt=b[0]-a[0]
    lat1,lon1,lat2,lon2=map(math.radians,(*a[1:],*b[1:]))
    dlon=lon2-lon1
    h=math.sin((lat2-lat1)/2)**2+math.cos(lat1)*math.cos(lat2)*math.sin(dlon/2)**2
    km=2*6371.0088*math.asin(math.sqrt(min(1,max(0,h))))
    y=math.sin(dlon)*math.cos(lat2)
    x=math.cos(lat1)*math.sin(lat2)-math.sin(lat1)*math.cos(lat2)*math.cos(dlon)
    angle=(math.degrees(math.atan2(y,x))+360)%360
    return dt,km,km*1000/dt if dt>0 else None,angle

def quantiles(values):
    a=sorted(values)
    return {str(q):round(a[int((len(a)-1)*q)],6) for q in (0,.01,.25,.5,.75,.95,.99,1)} if a else {}

counts=Counter()
speeds=[]
durations=[]
distance=[]
eligible=[]
cohort=Counter()
for icao,points in tracks.items():
    points.sort()
    prev=None
    for a,b in zip(points,points[1:]):
        counts["all_adjacent_pairs"]+=1
        dt,km,spd,angle=segment(a,b)
        if not 1<=dt<=900:
            counts["gap_outside_1_900_s"]+=1
            prev=None
            continue
        counts["segments_1_900_s"]+=1
        speeds.append(spd)
        durations.append(dt)
        distance.append(km)
        if km<=0.001:
            counts["displacement_le_1m"]+=1
        for upper in (250,350,400,600):
            if spd<=upper:
                counts[f"speed_le_{upper}_mps"]+=1
        if dt<5:
            counts["duration_lt_5_s"]+=1
        # A configurable screening cohort, illustrative not an operational speed limit.
        usable=5<=dt<=900 and km>0.001 and 0<spd<=400
        if usable:
            counts["screened_single_segment"]+=1
            if prev is not None:
                counts["screened_two_consecutive_segments"]+=1
                old_start,old_end,old_dt,old_angle=prev
                turn=abs((angle-old_angle+180)%360-180)
                irregularity=abs(dt-old_dt)/max(dt,old_dt)
                eligible.append((old_start,b[0],icao,dt,km,spd,angle,turn,irregularity))
                cohort[utc(b[0])[:10]]+=1
            prev=(a[0],b[0],dt,angle)
        else:
            prev=None
all_times=sorted(e[1] for e in eligible)
# Cut using chronological UTC days; no feature window can cross a boundary.
day_set=sorted(cohort)
cut1=datetime.fromisoformat(day_set[int(len(day_set)*.6)]+"T00:00:00+00:00").timestamp()
cut2=datetime.fromisoformat(day_set[int(len(day_set)*.8)]+"T00:00:00+00:00").timestamp()
split=Counter()
split_aircraft=defaultdict(set)
for start,end,icao,*_ in eligible:
    group="train" if end<cut1 else "validation" if start>=cut1 and end<cut2 else "test" if start>=cut2 else "excluded_cross_boundary"
    split[group]+=1
    split_aircraft[group].add(icao)
result={
    "source":{"path":str(path),"sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"gold_version":manifest["fact_flight_observation"]["version"],"silver_version":manifest["source_versions"]["silver/opensky_observations"],"observations_by_source":dict(sources)},
    "historical":{"aircraft":len(tracks),"first_utc":utc(min(t[0] for v in tracks.values() for t in v)),"last_utc":utc(max(t[0] for v in tracks.values() for t in v)),"counts":dict(counts),"speed_quantiles_mps":quantiles(speeds),"duration_quantiles_s":quantiles(durations),"distance_quantiles_km":quantiles(distance),"turn_quantiles_deg":quantiles([e[7] for e in eligible]),"irregularity_quantiles":quantiles([e[8] for e in eligible]),"eligible_days":len(day_set),"split_utc":{"validation_from":utc(cut1),"test_from":utc(cut2),"counts":dict(split),"aircraft_counts":{g:len(v) for g,v in split_aircraft.items()},"train_test_aircraft_overlap":len(split_aircraft["train"]&split_aircraft["test"])}},
    "cube_crosscheck":{"positions":sum(sources.values()),"distinct_aircraft":len(aircraft),"sum_hourly_distinct_aircraft":sum(map(len,hour_counts.values())),"sum_region_distinct_aircraft":sum(map(len,region_counts.values())),"sum_daily_distinct_aircraft":sum(map(len,days.values())),"hours":len(hour_counts),"regions":len(regions),"days":len(days)}
}
out=Path("audit/sprint2_5/evidence/historical_profile.json")
out.write_text(json.dumps(result,indent=2),encoding="utf-8")
print(json.dumps(result,indent=2))
