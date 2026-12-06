"""Export a daily snapshot for the AeroWatch dashboard."""

import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("day", type=date.fromisoformat)
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("AeroWatch - Dashboard")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    base = "/app/data/delta"
    silver = spark.read.format("delta").load(f"{base}/silver/opensky_observations")
    observations = silver.where(F.to_date("position_at") == F.lit(args.day))
    summary = observations.agg(
        F.count("*").alias("positions"),
        F.countDistinct("icao24").alias("aircraft"),
        F.max("position_time").alias("latest"),
    ).first().asDict()

    latest = Window.partitionBy("icao24").orderBy(F.col("position_at").desc())
    aircraft = (
        observations.withColumn("rank", F.row_number().over(latest))
        .where("rank = 1")
        .select("icao24", "callsign", "latitude", "longitude", "altitude_m",
                "vitesse_m_s", "position_time")
        .orderBy("icao24")
    )

    trajectories = observations.groupBy("icao24").agg(
        F.sort_array(F.collect_list(F.struct(
            "position_time", "latitude", "longitude"
        ))).alias("track")
    )
    aircraft = aircraft.join(trajectories, "icao24").orderBy("icao24")

    gold = spark.read.format("delta").load(f"{base}/gold/opensky_hourly_kpis")
    hourly = (
        gold.where(F.to_date("heure_utc") == F.lit(args.day))
        .orderBy("heure_utc")
        .withColumn("heure_utc", F.date_format("heure_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    )
    hourly_rows = [row.asDict() for row in hourly.collect()]
    if sum(row["nb_positions"] for row in hourly_rows) != summary["positions"]:
        raise RuntimeError("Silver et Gold diffèrent pour cette date. Recalcule Gold.")

        segment_atypique = None
    scores_path = f"{base}/gold/opensky_trajectory_scores"

    if Path(scores_path, "_delta_log").is_dir():
        meilleur_segment = (
            spark.read.format("delta").load(scores_path)
            .filter(F.to_date("fin_utc") == F.lit(args.day))
            .orderBy(F.col("score_atypicite").desc(), "fin_utc", "icao24")
            .select(
                "icao24",
                F.date_format("fin_utc", "HH:mm:ss").alias("fin_utc"),
                "score_atypicite",
            )
            .first()
        )

        if meilleur_segment is not None:
            segment_atypique = meilleur_segment.asDict()

    document = {
        "day": args.day.isoformat(),
        "summary": summary,
        "aircraft": [row.asDict(recursive=True) for row in aircraft.collect()],
        "hourly": hourly_rows,
        "segment_atypique": segment_atypique,
    }
    destination = Path(f"{base}/exports/dashboard.json")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(json.dumps(document, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(destination)
    print(f"Export : {destination} · {summary['positions']} positions")
finally:
    spark.stop()
