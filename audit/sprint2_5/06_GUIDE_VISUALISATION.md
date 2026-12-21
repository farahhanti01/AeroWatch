# Sprint 2.5 — Guide de visualisation personnelle
```powershell
Set-Location C:\Dev\Projects\AeroWatch
docker compose -p aerowatch-recette ps -a
git branch --show-current
```

## CDC et sécurité

```powershell
Invoke-RestMethod http://localhost:8083/connectors/alert-rules/status
$c = Invoke-RestMethod http://localhost:8083/connectors/alert-rules/config
$c.'database.user'
$c.'slot.name'
$c.'publication.name'
Invoke-RestMethod http://localhost:8083/connectors/alert-rules/offsets
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT rolname,rolsuper,rolreplication,rolcreaterole,rolcreatedb FROM pg_roles WHERE rolname IN ('aerowatch','aerowatch_cdc');"
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic aerowatch.public.alert_rules
Get-Content audit/sprint2_5/evidence/cdc_security_validation.json
Get-Content audit/sprint2_5/evidence/post_security_flink_probe.txt
Get-Content audit/sprint2_5/evidence/security_rotation.json
Get-ChildItem checkpoints/cdc_alert_rules/commits
```

Attendu : rôle CDC dédié, slot/publication conservés, 27 records archivés à offset final 27, zéro doublon, cinq tombstones; Flink a reçu la règle de recette post-migration. Pour suivre le flux continu CDC (uniquement quand mémoire suffisante) :

```powershell
docker compose -p aerowatch-recette -f compose.yaml -f audit/sprint2_5/evidence/runtime.yaml up -d --no-deps spark-cdc-archive
docker compose -p aerowatch-recette logs --tail 30 spark-cdc-archive
```

## Spark SQL — CDC, qualité, cube et ML

Exécuter lorsque les tâches lourdes Airflow sont terminées (ressources limitées) :

```powershell
$sp=@('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy','--packages','io.delta:delta-spark_2.12:3.2.0','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog')
docker compose -p aerowatch-recette run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark @sp
```

```sql
SELECT offset, operation, rule_id, is_tombstone, source_timestamp, kafka_timestamp, ingested_at FROM delta.`/app/data/delta/bronze/cdc_alert_rules` ORDER BY offset;
SELECT topic,partition,offset,count(*) FROM delta.`/app/data/delta/bronze/cdc_alert_rules` GROUP BY topic,partition,offset HAVING count(*)>1;
SELECT count(*) FROM delta.`/app/data/delta/quarantine/metar`;
SELECT count(*) FROM delta.`/app/data/delta/test/sprint25_gate/quarantine/opensky_observations` WHERE latitude=95;
DESCRIBE HISTORY delta.`/app/data/delta/test/sprint25_gate/observations`;
SELECT grouping_mask, count(*) AS cells, sum(position_count) AS total FROM delta.`/app/data/delta/gold/air_traffic_cube` GROUP BY grouping_mask ORDER BY grouping_mask;
SELECT * FROM delta.`/app/data/delta/gold/air_traffic_cube` WHERE grouping_mask=7;
SELECT * FROM delta.`/app/data/delta/gold/air_traffic_cube` WHERE grouping_mask=6;
SELECT * FROM delta.`/app/data/delta/gold/air_traffic_rollup` WHERE grouping_mask=3 ORDER BY month_utc;
SELECT * FROM delta.`/app/data/delta/gold/air_traffic_grouping_sets` WHERE grouping_mask=1;
SELECT split,count(*) FROM delta.`/app/data/delta/gold/historical_motion_features` GROUP BY split;
SELECT prediction,count(*),avg(score_atypicite) FROM delta.`/app/data/delta/gold/historical_motion_scores` GROUP BY prediction;
```

Quitter avec EXIT;. Le masque 7 du cube est total global, 6 conserve uniquement la source. Les nombres distincts ne s'additionnent pas entre cellules ou masques. Les 675 cellules attendues du cube et tests de référence sont dans evidence/cube_expected.json.

## Great Expectations
```powershell
Get-Content audit/sprint2_5/evidence/quality_gate_validation.json
Get-ChildItem data/delta/exports/quality -File | Sort-Object LastWriteTime -Descending | Select-Object -First 6 | ForEach-Object { Get-Content $_.FullName }
```
Attendu : candidat invalide refusé, table de test version 0 inchangée, correction version 1 de même empreinte. Aucun mélange avec les tables métier.

## Airflow et MLflow
Airflow http://localhost:8082 ; Flink http://localhost:8081 ; Connect http://localhost:8083/connectors ; MLflow http://localhost:5000.
```powershell
docker compose -p aerowatch-recette exec -T airflow airflow tasks list aerowatch_lakehouse
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state sprint25-20261218-01
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state sprint25-20261218-02
Get-Content data/delta/exports/bi/historical_ml_summary.json
Get-ChildItem data/raw/sprint25/models -Directory
Get-Content audit/sprint2/evidence/mlflow_run3.json
```
Les deux expériences MLflow sont AeroWatch - K-means trajectoires et AeroWatch - historique geometrique. Les modèles évaluent des comportements atypiques et aucune prévision de danger aérien.

## Catalogue et exports
```powershell
$cat=Get-Content data/delta/exports/operations/catalog.json -Raw | ConvertFrom-Json
$cat.tables | Select-Object table,layer,rows,version,classification | Format-Table -AutoSize
$cat.tables | Where-Object table -eq 'bronze/cdc_alert_rules' | ConvertTo-Json -Depth 12
Get-Content data/delta/exports/bi/cube_manifest.json
Get-ChildItem data/delta/exports/bi
Get-ChildItem data/delta/exports/operations
```

## Résultats finaux à visualiser
Les deux DAG sont SUCCESS (18 tâches chacun), 36 tables du catalogue, cube 675 lignes, rollup 702, grouping sets 850. Run historique final 25c948cd18ab421f919ceb2719a7e8e8, K=4, silhouette test 0,4079285447 sur 49268 fenêtres, ARI validation 0,4984693785. Run streaming final 8e15b36b4733487e94785606b7aa7d69, 7 scores et métriques train conservées.
```powershell
Invoke-RestMethod 'http://localhost:5000/api/2.0/mlflow/runs/get?run_id=25c948cd18ab421f919ceb2719a7e8e8' | Select-Object -ExpandProperty run
Invoke-RestMethod 'http://localhost:5000/api/2.0/mlflow/runs/get?run_id=8e15b36b4733487e94785606b7aa7d69' | Select-Object -ExpandProperty run
Get-Content audit/sprint2_5/evidence/idempotence_implementation.json
Get-Content audit/sprint2_5/evidence/interfaces_implementation_final.json
Get-Content audit/sprint2_5/evidence/security_network_auth_final.json
```
Si après reprise Docker le scheduler Airflow fonctionne mais le port 8082 refuse la connexion, vérifier l'absence d'écoute HTTP interne puis démarrer uniquement le webserver dans le conteneur existant (solution utilisée et validée le 19 décembre, ne pas relancer si déjà disponible) :
```powershell
docker compose -p aerowatch-recette exec -d airflow airflow webserver -p 8080 -w 1 --pid /tmp/aerowatch-web-final.pid --stdout /tmp/aerowatch-web-final.out --stderr /tmp/aerowatch-web-final.err
Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8082/health
```
