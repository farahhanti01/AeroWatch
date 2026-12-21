import csv,json
from collections import Counter
from pathlib import Path
fields=("altitude_m","vitesse_m_s","cap_deg","airport_id","station_id","temp_c","visibility_m","wind_speed_mps","wind_dir_degrees","pressure_hpa","wx_string","flight_category")
counts={}
matched=Counter()
with open("data/delta/exports/bi/fact_flight_observation.csv",encoding="utf-8",newline="") as f:
    for row in csv.DictReader(f):
        group=counts.setdefault(row["source"],Counter())
        group["rows"]+=1
        for field in fields:
            group[field+"_missing"]+=not row[field]
        if row["station_id"]:
            matched["rows"]+=1
            for field in fields[5:]:
                matched[field+"_missing"]+=not row[field]
result={"by_source":counts,"weather_matched":matched}
Path("audit/sprint2/evidence/missing_values.json").write_text(json.dumps(result,indent=2),encoding="utf-8")
print(json.dumps(result,indent=2))
