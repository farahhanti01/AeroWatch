"""Independently compare final airport export with the official frozen CSV."""
import csv
import hashlib
import json
import re
from pathlib import Path

raw=Path("data/raw/sprint2")
source={}
with (raw/"airports.csv").open(encoding="utf-8",newline="") as f:
    for row in csv.DictReader(f):
        assert row["id"] not in source
        source[row["id"]]=row
n=0
with Path("data/delta/exports/bi/dim_airport.csv").open(encoding="utf-8",newline="") as f:
    for row in csv.DictReader(f):
        original=source.pop(row["airport_id"])
        for col in ("ident","name","type","gps_code","iata_code","iso_country","iso_region","municipality"):
            assert row[col]==original[col],(row["airport_id"],col,row[col],original[col])
        expected=original["icao_code"] if re.fullmatch("[A-Z]{4}",original["icao_code"]) else ""
        assert row["icao_code"]==expected,(row["airport_id"],"icao_code")
        assert float(row["latitude"])==float(original["latitude_deg"]) and float(row["longitude"])==float(original["longitude_deg"])
        n+=1
assert not source
snapshots={}
for name in ("airports.csv","metars.xml.gz","metars_recent.xml"):
    meta=json.loads((raw/(name+".json")).read_text(encoding="utf-8"))
    sha=hashlib.sha256((raw/name).read_bytes()).hexdigest()
    assert sha==meta["sha256"]
    snapshots[name]=sha
result={"status":"PASS","airport_rows_compared":n,"snapshots":snapshots}
Path("audit/sprint2/evidence/official_source_verification.json").write_text(json.dumps(result,indent=2),encoding="utf-8")
print(json.dumps(result,indent=2))
