import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

GOLD_PATH = "/app/data/delta/gold/opensky_hourly_kpis"
EXPORT_PATH = Path("/app/data/delta/exports/opensky_hourly_kpis.json")

parser = argparse.ArgumentParser(description="Exporter les KPI Gold d'une journée UTC.")
parser.add_argument("jour_utc", type=date.fromisoformat)
args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("AeroWatch - Export des KPI Gold")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

try:
    kpis = spark.read.format("delta").load(GOLD_PATH)
    selection = kpis.where(F.to_date("heure_utc") == F.lit(args.jour_utc))
    rows = [
        row.asDict()
        for row in selection.orderBy("heure_utc").withColumn(
            "heure_utc", F.date_format("heure_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'")
        ).collect()
    ]

    EXPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    document = {"jour_utc": args.jour_utc.isoformat(), "kpis": rows}
    EXPORT_PATH.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    print(f"{len(rows)} créneaux exportés dans {EXPORT_PATH}")
finally:
    spark.stop()
