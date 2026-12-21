"""Independent expected cube subtotals on verified Gold export; no Delta writes."""
import csv,json
from collections import defaultdict
from pathlib import Path
groups=defaultdict(lambda:defaultdict(lambda:{"n":0,"aircraft":set(),"speed_count":0,"weather":0,"airport":0}))
with open("data/delta/exports/bi/fact_flight_observation.csv",encoding="utf-8",newline="") as file:
    for r in csv.DictReader(file):
        dims=(r["position_at"][:10],r["region_id"],r["source"])
        for mask in range(8):
            key=tuple(None if mask & (1<<(2-i)) else value for i,value in enumerate(dims))
            g=groups[mask][key]
            g["n"]+=1
            g["aircraft"].add(r["icao24"])
            g["speed_count"]+=bool(r["vitesse_m_s"])
            g["weather"]+=bool(r["station_id"])
            g["airport"]+=bool(r["airport_id"])
result={}
for mask,cells in groups.items():
    result[str(mask)]={
      "cells":len(cells),
      "position_sum":sum(g["n"] for g in cells.values()),
      "distinct_sum_non_additive":sum(len(g["aircraft"]) for g in cells.values()),
      "speed_count":sum(g["speed_count"] for g in cells.values()),
      "weather_count":sum(g["weather"] for g in cells.values()),
      "airport_count":sum(g["airport"] for g in cells.values())
    }
assert all(g["position_sum"]==267368 for g in result.values())
assert result["7"]["distinct_sum_non_additive"]==2349
assert all(g["speed_count"]==88 and g["weather_count"]==58 and g["airport_count"]==267323 for g in result.values())
result["total_cube_rows"]=sum(g["cells"] for g in result.values())
Path("audit/sprint2_5/evidence/cube_expected.json").write_text(json.dumps(result,indent=2),encoding="utf-8")
print(json.dumps(result,indent=2))
