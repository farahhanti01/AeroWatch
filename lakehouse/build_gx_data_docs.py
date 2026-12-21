"""Airflow documentation task. Reads quarantine only; does not reconstruct Silver."""
import json
from pyspark.sql import SparkSession
from gx_docs import ROOT, EXPORTS, DATASETS, build_docs
from gx_quarantine import columns_for, summary, table_names


def main():
    spark = SparkSession.builder.appName("AeroWatch GX Data Docs").config(
        "spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    quarantine=[]
    try:
        for name in table_names(ROOT/"data/delta/quarantine"):
            path=ROOT/"data/delta/quarantine"/name
            frame=spark.read.format("delta").load(str(path))
            version=spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version").first()[0]
            selected=frame.select(*columns_for(name,frame.columns))
            quarantine.append(summary(name,(row.asDict() for row in selected.toLocalIterator()),version))
    finally:
        spark.stop()
    manifest=build_docs(quarantine=quarantine)
    # An actual pipeline validation must have a matching persisted native result.
    latest={}
    for record in manifest["legacy"]:
        latest.setdefault(record["dataset"], record)
    native={record["attempt"]:record for record in manifest["native"]}
    missing=[]
    for name in DATASETS:
        published=latest.get(name)
        if published is None or published["attempt"] not in native:
            missing.append(name)
    if missing:
        raise RuntimeError("GX native candidate results missing for latest publication: "+", ".join(missing))
    print("GX Data Docs built with",len(manifest["native"]),"validation results")


if __name__=="__main__":
    main()
