"""Keep the existing Bronze history if its business rows match the source CSV."""
from pathlib import Path
import runpy
from pyspark.sql import SparkSession

path="/app/data/delta/bronze/opensky_history"
if not Path(path,"_delta_log").is_dir():
    runpy.run_path("/app/ingestion/batch/load_opensky_history.py",run_name="__main__")
else:
    spark=SparkSession.builder.appName("AeroWatch existing Bronze check").getOrCreate()
    try:
        source=spark.read.option("header",True).csv("/app/data/samples/opensky_aviation_dataset.csv")
        bronze=spark.read.format("delta").load(path).select(*source.columns)
        if source.exceptAll(bronze).count() or bronze.exceptAll(source).count():
            raise ValueError("Existing Bronze differs from frozen CSV")
        print("Existing Bronze verified",bronze.count())
    finally:
        spark.stop()
