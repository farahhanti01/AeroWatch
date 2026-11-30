from pyspark.sql import SparkSession

SILVER_PATH = "/app/data/delta/silver/opensky_observations"
GOLD_PATH = "/app/data/delta/gold/opensky_hourly_kpis"

spark = (
    SparkSession.builder
    .appName("AeroWatch - KPI horaires Gold")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    observations = spark.read.format("delta").load(SILVER_PATH)
    observations.createOrReplaceTempView("opensky_observations")

    kpis = spark.sql("""
        SELECT
            date_trunc('HOUR', position_at) AS heure_utc,
            COUNT(*) AS nb_positions,
            COUNT(DISTINCT icao24) AS nb_appareils_distincts,
            COUNT(vitesse_m_s) AS nb_positions_avec_vitesse,
            ROUND(AVG(vitesse_m_s), 2) AS vitesse_moyenne_m_s
        FROM opensky_observations
        GROUP BY date_trunc('HOUR', position_at)
    """)

    kpis.write.format("delta").mode("overwrite").save(GOLD_PATH)

    resultat = spark.read.format("delta").load(GOLD_PATH)
    resultat.orderBy("heure_utc", ascending=False).show(10, truncate=False)
    resultat.selectExpr(
        "COUNT(*) AS nb_heures",
        "COALESCE(SUM(nb_positions), 0) AS total_positions",
        "COALESCE(SUM(nb_positions_avec_vitesse), 0) AS total_positions_avec_vitesse",
    ).show()
finally:
    spark.stop()
