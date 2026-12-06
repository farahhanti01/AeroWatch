from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F
import mlflow
from math import sqrt

spark = (
    SparkSession.builder
    .appName("AeroWatch - K-means")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

variables_ml = [
    "vitesse_moyenne_m_s",
    "altitude_moyenne_m",
    "variation_altitude_m",
    "variation_cap_deg",
]

try:
    segments = spark.read.format("delta").load(
        "/app/data/delta/gold/opensky_trajectory_segments"
    )
    complets = segments.dropna(subset=variables_ml)

    # Choisir un instant de coupure autour de 80 % des fins de segment.
    fins = complets.select(F.col("fin_utc").cast("long").alias("fin_s"))
    seuils = fins.approxQuantile("fin_s", [0.8], 0)
    if not seuils:
        raise ValueError("Aucun segment complet pour K-means.")

    coupure = F.timestamp_seconds(F.lit(int(seuils[0])))
    train = complets.filter(F.col("fin_utc") < coupure)
    test = complets.filter(F.col("debut_utc") >= coupure)

    nb_train = train.count()
    nb_test = test.count()
    print(f"Segments d'entraînement : {nb_train}")
    print(f"Segments d'évaluation : {nb_test}")

    if nb_train < 4 or nb_test < 2:
        raise ValueError("Pas assez de segments de chaque côté de la coupure.")

    assembleur = VectorAssembler(inputCols=variables_ml, outputCol="brut")
    train_vecteurs = assembleur.transform(train)
    test_vecteurs = assembleur.transform(test)

    scaler = StandardScaler(inputCol="brut", outputCol="features", withMean=True)
    scaler_modele = scaler.fit(train_vecteurs)
    train_prepare = scaler_modele.transform(train_vecteurs).cache()
    test_prepare = scaler_modele.transform(test_vecteurs)

    evaluateur = ClusteringEvaluator(metricName="silhouette")
    essais = []

    for k in (2, 3, 4):
        modele = KMeans(k=k, seed=42).fit(train_prepare)
        predictions = modele.transform(train_prepare)
        if predictions.select("prediction").distinct().count() >= 2:
            score = evaluateur.evaluate(predictions)
            essais.append((score, k, modele))
            print(f"k={k} | silhouette entraînement : {score:.4f}")

    if not essais:
        raise ValueError("K-means n'a trouvé aucun regroupement évaluable.")

    _, meilleur_k, meilleur_modele = max(essais, key=lambda essai: essai[0])
    predictions_test = meilleur_modele.transform(test_prepare)

    print(f"k retenu : {meilleur_k}")
    if predictions_test.select("prediction").distinct().count() >= 2:
        print(f"Silhouette période récente : {evaluateur.evaluate(predictions_test):.4f}")
    else:
        print("Silhouette période récente : indisponible, un seul groupe prédit.")

    predictions_test.groupBy("prediction").count().orderBy("prediction").show()
    mlflow.set_tracking_uri("file:///app/data/mlflow")
    mlflow.set_experiment("AeroWatch - K-means trajectoires")

    with mlflow.start_run(run_name="comparaison-kmeans"):
        mlflow.log_params({
            "k_retenu": meilleur_k,
            "seed": 42,
            "variables": ", ".join(variables_ml),
            "coupure_epoch_utc": int(seuils[0]),
        })
        mlflow.log_metrics({
            "segments_entrainement": nb_train,
            "segments_evaluation": nb_test,
        })

        for score, k, _ in essais:
            mlflow.log_metric(f"silhouette_entrainement_k{k}", score)

        if predictions_test.select("prediction").distinct().count() >= 2:
            mlflow.log_metric(
                "silhouette_periode_recente",
                evaluateur.evaluate(predictions_test),
            )

        print(f"Essai MLflow enregistré : {mlflow.active_run().info.run_id}")
        centres = [centre.tolist() for centre in meilleur_modele.clusterCenters()]

    def distance_au_centre(features, prediction):
        centre = centres[prediction]
        return sqrt(sum((valeur - moyenne) ** 2 for valeur, moyenne in zip(features, centre)))

    calculer_distance = F.udf(distance_au_centre, "double")
    scores = predictions_test.withColumn(
        "score_atypicite",
        calculer_distance(F.col("features"), F.col("prediction")),
    ).drop("brut", "features")

    destination = "/app/data/delta/gold/opensky_trajectory_scores"
    scores.write.format("delta").mode("overwrite").save(destination)

    print(f"Segments notés : {scores.count()}")
    scores.select("icao24", "fin_utc", "prediction", "score_atypicite").orderBy(
        F.col("score_atypicite").desc()
    ).show(5, truncate=False)
finally:
    spark.stop()