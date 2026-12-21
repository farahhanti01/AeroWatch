"""Read-only quarantine summaries. Reasons follow the existing Silver predicates."""
from collections import Counter
import math
import re

TABLES=("ourairports","metar","opensky_history","opensky_stream")
METAR_COLUMNS=("station_id","event_id","observed_at","latitude","longitude","temp_c",
               "wind_speed_kt","wind_dir_degrees","visibility_statute_mi","altim_in_hg")
AIRPORT_COLUMNS=("airport_id","ident","name","latitude","longitude")


def in_bounds(value, low, high):
    return value is not None and math.isfinite(value) and low <= value <= high


def reasons(name,row):
    if row.get("quality_reason"):
        return [row["quality_reason"]]
    if row.get("motif_rejet"):
        return [row["motif_rejet"]]
    issues=[]
    if name=="metar":
        if not row.get("event_id"): issues.append("event_id manquant")
        if not re.fullmatch("[A-Z0-9]{3,6}",row.get("station_id") or ""): issues.append("station_id invalide")
        if row.get("observed_at") is None: issues.append("observed_at manquant")
        for field,low,high in (("latitude",-90,90),("longitude",-180,180)):
            if not in_bounds(row.get(field),low,high): issues.append(f"{field} hors bornes [{low}, {high}] ou absente")
        for field,low,high in (("temp_c",-100,70),("wind_speed_kt",0,300),("wind_dir_degrees",0,360),("visibility_statute_mi",0,200),("altim_in_hg",20,35)):
            if row.get(field) is not None and not in_bounds(row[field],low,high): issues.append(f"{field} hors bornes [{low}, {high}]")
    elif name=="ourairports":
        for field in ("airport_id","ident","name"):
            if row.get(field) is None: issues.append(f"{field} manquant")
        for field,low,high in (("latitude",-90,90),("longitude",-180,180)):
            if not in_bounds(row.get(field),low,high): issues.append(f"{field} hors bornes [{low}, {high}] ou absente")
    return issues or ["Motif non conservé ou non déterminable"]


def summary(name,rows,version):
    counts=Counter();sample=[];total=0
    for row in rows:
        total+=1;why=reasons(name,row);counts.update(why)
        if len(sample)<100:
            safe={"reasons":why}
            for field in ("station_id","observed_at","position_at","latitude","longitude"):
                if field in row:
                    v=row[field];safe[field]=v.isoformat() if hasattr(v,"isoformat") else v
            sample.append(safe)
    return {"table":"quarantine/"+name,"version":version,"rows":total,
            "reason_source":"Reconstructed from original predicate" if name in ("metar","ourairports") else "Stored rejection reason",
            "reasons":[{"reason":key,"count":count} for key,count in counts.most_common()],"sample":sample}


def columns_for(name,available):
    wanted=METAR_COLUMNS if name=="metar" else AIRPORT_COLUMNS if name=="ourairports" else ("motif_rejet","quality_reason","position_at","latitude","longitude")
    return [c for c in wanted if c in available]


def table_names(base):
    names=list(TABLES)
    gate=base/"quality_gate"
    if gate.is_dir():
        names.extend("quality_gate/"+p.name for p in gate.iterdir() if (p/"_delta_log").is_dir())
    return names
