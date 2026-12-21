# Sprint 2 — visualisation personnelle
```powershell
Set-Location C:\Dev\Projects\AeroWatch
docker compose -p aerowatch-recette ps -a
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic aviation.weather.raw
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic aviation.weather.raw --from-beginning --max-messages 2 --timeout-ms 10000
Get-Content data/raw/sprint2/airports.csv -TotalCount 4
Get-Content data/raw/sprint2/weather_offsets.json
```
Airflow http://localhost:8082 (DAG aerowatch_lakehouse); mot de passe local dans le conteneur, à consulter personnellement.
```powershell
docker compose -p aerowatch-recette exec -T airflow cat /opt/airflow/standalone_admin_password.txt
docker compose -p aerowatch-recette exec -T airflow airflow tasks list aerowatch_lakehouse
docker compose -p aerowatch-recette exec -T airflow airflow dags list-runs -d aerowatch_lakehouse
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state sprint2-20261218-01
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state sprint2-20261218-02
```
MLflow UI http://localhost:5000, démarrer le conteneur de consultation existant lorsque les jobs lourds sont terminés.
```powershell
docker start aerowatch-recette-mlflow-ui
Get-ChildItem data/raw/sprint2/models -Directory
Get-ChildItem data/delta/exports/bi
Get-Content data/delta/exports/bi/manifest.json
```
Spark SQL (exécuter lorsque le DAG ne travaille pas, pour préserver la RAM).
```powershell
$sp=@('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy','--packages','io.delta:delta-spark_2.12:3.2.0','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog')
docker compose -p aerowatch-recette run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark @sp
```
```sql
SELECT station_id, observed_at, temp_c, visibility_m, wind_speed_mps, pressure_hpa FROM delta.`/app/data/delta/silver/metar` LIMIT 20;
SELECT airport_id, ident, icao_code, iata_code, name, iso_country FROM delta.`/app/data/delta/silver/airports` LIMIT 20;
SELECT source, count(*) AS n, count(station_id) AS weather, count(airport_id) AS airport, count(flink_decision) AS flink FROM delta.`/app/data/delta/silver/flight_observations_enriched` GROUP BY source;
SELECT station_id, weather_age_s, weather_distance_km, position_at, observed_at FROM delta.`/app/data/delta/silver/flight_observations_enriched` WHERE station_id IS NOT NULL LIMIT 20;
SELECT count(*) FROM delta.`/app/data/delta/bronze/metar`;
SELECT count(*) FROM delta.`/app/data/delta/quarantine/metar`;
SELECT sum(position_count), sum(speed_count) FROM delta.`/app/data/delta/gold/fact_air_traffic_hourly`;
SELECT anomaly_type, count(*) FROM delta.`/app/data/delta/gold/fact_flight_anomalies` GROUP BY anomaly_type;
```
Quitter avec EXIT;. Great Expectations : consulter les logs des tâches validate_opensky_silver et validate_enriched_silver dans Airflow.

## Résultats attendus finalisés
METAR Kafka 5318, Delta Bronze 5318, Silver 5299, quarantaine 19. Aéroports 86581 dans Bronze et Silver. 267368 positions Gold, 58/88 positions du flux associées à un rapport, 43/88 à un aéroport proche, 85/88 à Flink. 21 alertes, 7 scores et 74 fenêtres. Trois runs Airflow réussis de 14 tâches; 8/8 empreintes identiques entre les deux derniers. MLflow K=2, 43 train, 7 test, silhouette test indisponible; run final 3385d51a31914ff3825115336453ab94.
```powershell
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state sprint2-20261218-03
Invoke-RestMethod 'http://localhost:5000/api/2.0/mlflow/runs/get?run_id=3385d51a31914ff3825115336453ab94' | ConvertTo-Json -Depth 12
Get-Content audit/sprint2/evidence/run1_structured_results.txt
Get-Content audit/sprint2/evidence/idempotence_final.json
python audit/sprint2/evidence/verify_public_sources.py
Get-ChildItem data/delta/exports/operations
Get-ChildItem data/delta/exports/bi
```
Les interfaces HTTP vérifiées : Flink 8081, Airflow 8082, Connect 8083, MLflow 5000. Flink est restauré depuis checkpoint 63; Spark résultats actif. Pour la reprise ultérieure, conserver l'ensemble des checkpoints et utiliser le guide Sprint 1. Ne pas démarrer de nouveaux jobs Batch lourds en parallèle des services streaming sans observer la mémoire.
