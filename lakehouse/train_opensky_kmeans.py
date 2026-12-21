from math import sqrt
from pathlib import Path
import json

import mlflow
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F

BASE = "/app/data/delta/gold"
spark = SparkSession.builder.appName("AeroWatch - K-means").config(
    "spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
variables_ml = ["vitesse_moyenne_m_s","altitude_moyenne_m","variation_altitude_m","variation_cap_deg",
                "variation_vitesse_m_s","duree_s","distance_km"]

def save_scores(scores):
    scores.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(f"{BASE}/opensky_trajectory_scores")

def main():
    segments = spark.read.format("delta").load(f"{BASE}/opensky_trajectory_segments")
    version = spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/opensky_trajectory_segments`").select("version").first()[0]
    complete = segments.dropna(subset=variables_ml).cache()
    total, n_complete = segments.count(), complete.count()
    # Exclude segments crossing the temporal boundary from both sets.
    cutoff = complete.select(F.col("fin_utc").cast("long").alias("epoch")).approxQuantile("epoch",[.8],0)
    mlflow.set_tracking_uri("file:///app/data/mlflow")
    mlflow.set_experiment("AeroWatch - K-means trajectoires")
    with mlflow.start_run(run_name="sprint2-kmeans") as run:
        mlflow.log_params({"seed":42,"variables":",".join(variables_ml),"delta_version":version,
                          "cutoff_epoch":int(cutoff[0]) if cutoff else "unavailable"})
        mlflow.log_metrics({"segments_total":total,"segments_complets":n_complete})
        result = {"run_id":run.info.run_id,"total":total,"complete":n_complete,"delta_version":version}
        empty = segments.limit(0).withColumn("prediction",F.lit(None).cast("int")).withColumn("score_atypicite",F.lit(None).cast("double"))
        if cutoff:
            boundary = F.timestamp_seconds(F.lit(int(cutoff[0])))
            train = complete.where(F.col("fin_utc") < boundary).cache()
            test = complete.where(F.col("debut_utc") >= boundary).cache()
            n_train,n_test=train.count(),test.count()
        else:
            n_train,n_test=0,0
        mlflow.log_metrics({"segments_entrainement":n_train,"segments_evaluation":n_test})
        result.update(train=n_train,test=n_test)
        trials=[]
        evaluator=ClusteringEvaluator(metricName="silhouette")
        if n_train >= 4 and n_test >= 2:
            for k in (2,3,4):
                if k >= n_train:
                    continue
                assembler=VectorAssembler(inputCols=variables_ml,outputCol="brut")
                scaler=StandardScaler(inputCol="brut",outputCol="features",withMean=True)
                model=Pipeline(stages=[assembler,scaler,KMeans(k=k,seed=42)]).fit(train)
                preds=model.transform(train)
                groups=preds.select("prediction").distinct().count()
                if 2 <= groups < n_train:
                    score=evaluator.evaluate(preds)
                    trials.append((score,k,model))
                    mlflow.log_metric(f"silhouette_entrainement_k{k}",score)
        if not trials:
            result["status"]="INSUFFICIENT_DATA"
            mlflow.set_tag("evaluation_status","insufficient_data")
            save_scores(empty)
        else:
            _,k,model=max(trials,key=lambda trial:trial[0])
            mlflow.log_param("k_retenu",k)
            model_path=Path("/app/data/raw/sprint2/models") / run.info.run_id
            model.write().save(str(model_path))
            mlflow.log_artifacts(str(model_path),artifact_path="spark_pipeline")
            predictions=model.transform(test).cache()
            reloaded=PipelineModel.load(str(model_path)).transform(test)
            key=["icao24","debut_utc","fin_utc","prediction"]
            if predictions.select(*key).exceptAll(reloaded.select(*key)).count() or reloaded.select(*key).exceptAll(predictions.select(*key)).count():
                raise RuntimeError("Reloaded model predictions differ")
            groups=predictions.select("prediction").distinct().count()
            result.update(status="TRAINED",k=k,test_groups=groups,reload_equal=True,
                          train_silhouettes={str(kk):s for s,kk,_ in trials})
            if 2 <= groups < n_test:
                result["test_silhouette"]=evaluator.evaluate(predictions)
                mlflow.log_metric("silhouette_periode_recente",result["test_silhouette"])
            else:
                result["test_silhouette"]=None
            mlflow.set_tag("evaluation_status","valid" if result["test_silhouette"] is not None else "unavailable_cluster_count")
            centers=[center.tolist() for center in model.stages[-1].clusterCenters()]
            @F.udf("double")
            def score(features,prediction):
                return sqrt(sum((v-c)**2 for v,c in zip(features,centers[prediction])))
            scores=predictions.withColumn("score_atypicite",score("features","prediction")).drop("brut","features")
            save_scores(scores)
            result["scored"]=scores.count()
        mlflow.log_dict(result,"validation.json")
        print("ML_RESULT",json.dumps(result))

try:
    main()
finally:
    spark.stop()
