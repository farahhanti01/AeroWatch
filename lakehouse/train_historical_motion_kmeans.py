"""Independent temporal MLlib experiment on historical GPS-derived features."""
import json
import math
from pathlib import Path

import mlflow
from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

BASE = "/app/data/delta"
FEATURES = ["estimated_ground_speed_mps", "bearing_sin", "bearing_cos", "turn_deg",
            "estimated_acceleration_mps2", "duration_s", "interval_irregularity"]
spark = SparkSession.builder.appName("AeroWatch historical K-means").config(
    "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def ari(left, right):
    cells = left.select("feature_id", F.col("prediction").alias("a")).join(
        right.select("feature_id", F.col("prediction").alias("b")), "feature_id").groupBy("a","b").count().collect()
    a, b = {}, {}
    for row in cells:
        a[row.a] = a.get(row.a,0)+row["count"]
        b[row.b] = b.get(row.b,0)+row["count"]
    choose2 = lambda n: n*(n-1)/2
    pair_total = choose2(sum(a.values()))
    index = sum(choose2(r["count"]) for r in cells)
    sum_a, sum_b = sum(map(choose2,a.values())), sum(map(choose2,b.values()))
    expected = sum_a*sum_b/pair_total
    denominator = (sum_a+sum_b)/2-expected
    return (index-expected)/denominator if denominator else 1.0


def squared_distance(frame, model):
    centers = F.array(*[F.array(*[F.lit(float(v)) for v in c]) for c in model.clusterCenters()])
    center = F.element_at(centers,F.col("prediction")+1)
    differences = F.zip_with(vector_to_array("features"), center, lambda x,y:(x-y)*(x-y))
    return frame.withColumn("score_atypicite",F.sqrt(F.aggregate(differences,F.lit(0.0),lambda total,x:total+x)))


def main():
    features = spark.read.format("delta").load(f"{BASE}/gold/historical_motion_features")
    feature_version = spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/gold/historical_motion_features`").select("version").first()[0]
    if features.where(" OR ".join(f"{c} IS NULL OR isnan({c})" for c in FEATURES)).take(1):
        raise ValueError("Non-finite historical feature")
    splits = {r.split:r["count"] for r in features.groupBy("split").count().collect()}
    data = {}
    for split in ("train","validation","test"):
        data[split] = features.where(F.col("split")==split).repartition(4,"icao24").sortWithinPartitions("icao24","position_time").cache()
        data[split].count()
    assembler = VectorAssembler(inputCols=FEATURES,outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features",outputCol="features",withMean=True).fit(assembler.transform(data["train"]))
    prepared = {name:scaler.transform(assembler.transform(frame)).cache() for name,frame in data.items()}
    eval = ClusteringEvaluator(metricName="silhouette")
    trials = {}
    mlflow.set_tracking_uri("file:///app/data/mlflow")
    mlflow.set_experiment("AeroWatch - historique geometrique")
    with mlflow.start_run(run_name="historical-motion") as run:
        mlflow.log_params({"seed":42,"feature_version":feature_version,"features":",".join(FEATURES),
                          "train_before":"2019-07-19","validation_before":"2019-07-25",
                          "filter":"5-900s; displacement>1m; 0<estimated_ground_speed<=400m/s"})
        mlflow.log_metrics({f"segments_{k}":v for k,v in splits.items()})
        for k in (2,3,4):
            model = KMeans(k=k,seed=42,maxIter=30).fit(prepared["train"])
            predicted = model.transform(prepared["validation"])
            groups = predicted.select("prediction").distinct().count()
            if 2 <= groups < splits["validation"]:
                score = eval.evaluate(predicted)
                trials[k]=(score,model)
                mlflow.log_metric(f"validation_silhouette_k{k}",score)
        if not trials:
            mlflow.set_tag("evaluation_status","insufficient_clusters")
            print("HISTORICAL_ML_BLOCKED")
            return
        k = max(trials,key=lambda n:trials[n][0])
        chosen = trials[k][1]
        alternate = KMeans(k=k,seed=43,maxIter=30).fit(prepared["train"])
        stability = ari(chosen.transform(prepared["validation"]),alternate.transform(prepared["validation"]))
        # No hyperparameter selection on test.
        predicted = chosen.transform(prepared["test"]).cache()
        groups = predicted.groupBy("prediction").count().orderBy("prediction").collect()
        test_silhouette = eval.evaluate(predicted) if 2 <= len(groups)<splits["test"] else None
        train_silhouette = eval.evaluate(chosen.transform(prepared["train"]))
        pipeline = PipelineModel(stages=[assembler,scaler,chosen])
        model_path = Path("/app/data/raw/sprint25/models") / run.info.run_id
        pipeline.write().save(str(model_path))
        mlflow.log_artifacts(str(model_path),artifact_path="spark_pipeline")
        scores = squared_distance(predicted,chosen).cache()
        reloaded = PipelineModel.load(str(model_path))
        repeated = squared_distance(reloaded.transform(data["test"]),reloaded.stages[-1]).select(
            "feature_id",F.col("prediction").alias("reloaded_prediction"),F.col("score_atypicite").alias("reloaded_score"))
        differences = scores.join(repeated,"feature_id","full").where(
            "prediction IS NULL OR reloaded_prediction IS NULL OR prediction <> reloaded_prediction OR abs(score_atypicite-reloaded_score)>1e-9").count()
        if differences:
            raise ValueError(f"Reloaded prediction mismatch {differences}")
        scored = scores.drop("raw_features","features")
        fingerprint = scored.select(F.xxhash64("feature_id","prediction",F.round("score_atypicite",8)).alias("hash")).agg(F.sum(F.col("hash").cast("decimal(38,0)"))).first()[0]
        scored.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(f"{BASE}/gold/historical_motion_scores")
        quantiles=scores.approxQuantile("score_atypicite",[.5,.95,.99],0.001)
        per_cluster = [row.asDict() for row in scores.groupBy("prediction").agg(F.count("*").alias("n"),
            F.avg("estimated_ground_speed_mps").alias("mean_speed_mps"),F.avg("turn_deg").alias("mean_turn_deg"),
            F.avg("estimated_acceleration_mps2").alias("mean_acceleration_mps2"),
            F.avg("duration_s").alias("mean_duration_s"),F.avg("score_atypicite").alias("mean_distance")).orderBy("prediction").collect()]
        unseen = scores.join(data["train"].select("icao24").distinct(),"icao24","left_anti").count()
        result = {"run_id":run.info.run_id,"feature_version":feature_version,"splits":splits,"k":k,
                  "validation_silhouettes":{str(key):value[0] for key,value in trials.items()},
                  "train_silhouette":train_silhouette,"test_silhouette":test_silhouette,
                  "validation_seed_ari":stability,"test_clusters":[r.asDict() for r in groups],
                  "test_distance_quantiles":dict(zip(("p50","p95","p99"),quantiles)),
                  "cluster_interpretation":per_cluster,"test_unseen_aircraft_segments":unseen,
                  "reload_equal":True,"scores_fingerprint":str(fingerprint),"scored":scored.count(),"coverage_of_eligible_test":scored.count()/splits["test"]}
        mlflow.log_param("selected_k",k)
        mlflow.log_metrics({"train_silhouette":train_silhouette,"validation_seed_ari":stability,
                           "test_segments_scored":result["scored"],"test_score_p50":quantiles[0],
                           "test_score_p95":quantiles[1],"test_score_p99":quantiles[2]})
        if test_silhouette is not None:
            mlflow.log_metric("test_silhouette",test_silhouette)
        mlflow.set_tag("evaluation_status","valid" if test_silhouette is not None else "degenerate_test")
        mlflow.log_dict(result,"validation.json")
        # Stable local summary, allowing UI use of aggregated evaluation.
        out=Path(f"{BASE}/exports/bi/historical_ml_summary.json")
        temporary=out.with_suffix(".tmp")
        temporary.write_text(json.dumps(result,indent=2),encoding="utf-8")
        temporary.replace(out)
        print("HISTORICAL_ML_RESULT",json.dumps(result))


try:
    main()
finally:
    spark.stop()
