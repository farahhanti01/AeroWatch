"""Isolated negative-quality test; never writes an operational Silver table."""
import json
import os
import sys
from pathlib import Path
sys.path.insert(0,"/app/lakehouse")
from pyspark.sql import SparkSession, functions as F
from quality_gate import publish_validated, QualityGateError

spark=SparkSession.builder.appName("Sprint 2.5 gate fixture").config("spark.sql.shuffle.partitions","4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
path="/app/data/delta/test/sprint25_gate/observations"
os.environ["AEROWATCH_QUALITY_LOG"]="/app/audit/sprint2_5/evidence/quality_fixture"
os.environ["AEROWATCH_QUALITY_QUARANTINE"]="/app/data/delta/test/sprint25_gate/quarantine"
def state():
    table=spark.read.format("delta").load(path)
    version=spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version").first()[0]
    return {"version":version,"rows":table.count(),"hash":table.select(F.xxhash64(*table.columns).alias("hash")).agg(F.sum(F.col("hash").cast("decimal(38,0)"))).first()[0]}
try:
    valid=spark.createDataFrame([("a0e001",1000,33.0,-7.0),("a0e002",1001,34.0,-6.0)],"icao24 string,position_time long,latitude double,longitude double")
    publish_validated(valid,"opensky_observations",path)
    before=state()
    invalid=valid.withColumn("latitude",F.when(F.col("icao24")=="a0e001",95.0).otherwise(F.col("latitude")))
    try:
        publish_validated(invalid,"opensky_observations",path)
    except QualityGateError:
        pass
    else:
        raise AssertionError("Invalid candidate was published")
    after_failure=state()
    assert before==after_failure
    rejected=spark.read.format("delta").load(os.environ["AEROWATCH_QUALITY_QUARANTINE"]+"/opensky_observations")
    assert rejected.where("latitude=95").count()>=1
    publish_validated(valid,"opensky_observations",path)
    corrected=state()
    assert corrected["version"]==before["version"]+1 and corrected["hash"]==before["hash"] and corrected["rows"]==2
    result={"status":"PASS","before":before,"after_failure":after_failure,"after_correction":corrected,
            "quarantine_invalid":rejected.where("latitude=95").count(),"same_business_content":True}
    Path("/app/audit/sprint2_5/evidence/quality_gate_validation.json").write_text(json.dumps(result,default=str,indent=2))
    print("GATE_RESULT",json.dumps(result,default=str))
finally:
    spark.stop()
