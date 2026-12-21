import sys
from quality_gate import publish_validated

from pyspark.sql import SparkSession, Window, functions as F


spark = (
    SparkSession.builder
    .appName("AeroWatch - Silver commune")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

base = "/app/data/delta/silver"
cle = ["icao24", "position_time"]
test_reconciliation = "--test-reconciliation" in sys.argv

try:
    historique = spark.read.format("delta").load(f"{base}/opensky_history")
    flux = spark.read.format("delta").load(f"{base}/opensky_stream")

    # Le flux de démonstration utilise une seule partition Kafka.
    ordre_flux = Window.partitionBy(*cle).orderBy(F.col("offset").desc())
    flux = (
        flux.withColumn("rang", F.row_number().over(ordre_flux))
        .filter(F.col("rang") == 1)
        .drop("rang")
    )

    colonnes_communes = [
        "icao24", "position_time", "position_at", "longitude", "latitude"
    ]

    historique = historique.selectExpr(
        *colonnes_communes,
        "CAST(NULL AS STRING) AS callsign",
        "CAST(NULL AS DOUBLE) AS altitude_m",
        "CAST(NULL AS DOUBLE) AS vitesse_m_s",
        "CAST(NULL AS DOUBLE) AS cap_deg",
        "'historique' AS source",
    )

    flux = flux.selectExpr(
        *colonnes_communes,
        "callsign",
        "altitude_m",
        "vitesse_m_s",
        "cap_deg",
        "'flux' AS source",
    )

    if test_reconciliation:
        # Une même observation dans les deux sources, avec une vitesse côté flux.
        historique = historique.limit(1).cache()
        flux = (
            historique.withColumn("source", F.lit("flux"))
            .withColumn("vitesse_m_s", F.lit(230.0))
        )

    observations_brutes = historique.unionByName(flux)

    # Garder les lignes historiques dont la clé est absente du flux.
    historique_sans_chevauchement = historique.join(
        flux.select(*cle), on=cle, how="left_anti"
    )
    observations = historique_sans_chevauchement.unionByName(flux).dropDuplicates()

    cles_repetees = observations.groupBy(*cle).count().filter("count > 1")
    if cles_repetees.take(1):
        cles_repetees.show(5, truncate=False)
        raise ValueError("Des observations différentes partagent la même clé.")

    if test_reconciliation:
        lignes = observations.select("source", "vitesse_m_s").collect()
        if len(lignes) != 1 or lignes[0].source != "flux" or lignes[0].vitesse_m_s != 230.0:
            raise ValueError("Le test de réconciliation a échoué.")

        print("Test réussi : deux observations en entrée, une seule conservée depuis le flux.")
        sys.exit(0)

    lignes_retirees = observations_brutes.count() - observations.count()
    print(f"Lignes retirées lors de la consolidation : {lignes_retirees}")

    output_path = f"{base}/opensky_observations"
    publish_validated(observations, "opensky_observations", output_path)

    resultat = spark.read.format("delta").load(output_path)
    resultat.groupBy("source").count().orderBy("source").show()
    print(f"Total Silver : {resultat.count()}")

    doublons = resultat.groupBy(*cle).count().filter("count > 1")
    print(f"Nombre de clés répétées : {doublons.count()}")
finally:
    spark.stop()