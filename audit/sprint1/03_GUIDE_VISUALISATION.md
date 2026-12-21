# Sprint 1 · 03 · Guide de visualisation

## Préparation

Ouvrir PowerShell dans le dépôt. Les commandes utilisent le projet Compose de recette existant, ce qui permet de retrouver les volumes et les topics conservés.

```powershell
Set-Location C:\Dev\Projects\AeroWatch
git branch --show-current
docker compose -p aerowatch-recette ps -a
```

## Flink et Debezium

- Flink UI : http://localhost:8081 — Jobs, job actif, Checkpoints, onglet Metrics de l'opérateur Deduplicate. Compteurs aerowatch_duplicate_keys et aerowatch_expired_keys.
- Debezium Connect : http://localhost:8083/connectors

```powershell
Invoke-RestMethod http://localhost:8081/jobs/overview | ConvertTo-Json -Depth 8
Invoke-RestMethod http://localhost:8083/connectors | ForEach-Object { Invoke-RestMethod "http://localhost:8083/connectors/$_/status" | ConvertTo-Json -Depth 8 }
docker compose -p aerowatch-recette logs --tail 100 flink-taskmanager
```

## Kafka

Afficher les topics et les derniers offsets. Les messages de test final sont dans sprint1.final.*. Le flux réel d'origine est opensky.states.raw, les nouveaux résultats opérationnels utilisent aviation.*.

```powershell
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic opensky.states.raw
foreach ($suffix in @('flights.enriched','alerts','traffic.windows','dlq')) {
  docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic "sprint1.final.$suffix"
}
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic sprint1.final.alerts --from-beginning --max-messages 2 --timeout-ms 10000 --property print.key=true
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic sprint1.final.traffic.windows --from-beginning --max-messages 6 --timeout-ms 10000
```

Un rejeu de l'alerte est volontairement présent dans Kafka. Delta conserve une ligne par event_id.

## PostgreSQL

```powershell
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT * FROM public.alert_rules;"
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT slot_name, active FROM pg_replication_slots;"
```

Le seuil high_speed a été remis à 250 m/s après les scénarios. Les commandes ci-dessus sont en lecture seule.

## Delta Lake

Utiliser un Spark SQL temporaire, avec le cache Maven existant. Pour limiter la RAM, attendre la fin des autres vérifications Spark avant d'exécuter ces commandes.

```powershell
$sp = @('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy','--packages','io.delta:delta-spark_2.12:3.2.0','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog')
docker compose -p aerowatch-recette run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark @sp
```

Dans le terminal Spark SQL :

```sql
SELECT event_id, decision, threshold_mps, data_origin FROM delta.`/app/data/delta/test/sprint1_final/flink_results/enriched` ORDER BY position_time;
SELECT event_id, count(*) AS n FROM delta.`/app/data/delta/test/sprint1_final/flink_results/alerts` GROUP BY event_id HAVING count(*) > 1;
SELECT window_minutes, zone, position_count, distinct_aircraft FROM delta.`/app/data/delta/test/sprint1_final/flink_results/traffic_windows` ORDER BY window_start_ms, window_minutes;
SELECT reason, count(*) FROM delta.`/app/data/delta/test/sprint1_final/flink_results/dlq` GROUP BY reason;
SELECT count(*) FROM delta.`/app/data/delta/bronze/opensky_stream`;
DESCRIBE HISTORY delta.`/app/data/delta/bronze/opensky_stream`;
```

Quitter avec EXIT;. Les chemins sous data/delta/test sont réservés aux tests. Ne pas effacer les checkpoints ni les volumes.

```powershell
Get-ChildItem checkpoints\sprint1_final\flink_results -Directory
Get-ChildItem checkpoints\flink\sprint1-final -Directory
Get-Content checkpoints\opensky_stream\offsets\4
docker stats --no-stream
```

### Observer une modification et une suppression de règle

Ces commandes modifient réellement la règle partagée dans le PostgreSQL de recette. À utiliser pour une démonstration volontaire, collecteur arrêté. Le test déjà réalisé à 230 m/s est visible dans le journal et les résultats synthétiques conservés. Sans nouvel événement, le changement de règle met à jour le Broadcast State sans produire une nouvelle alerte.

```powershell
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps=220 WHERE rule_id='high_speed';"
docker compose -p aerowatch-recette logs --tail 30 flink-taskmanager
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps=250 WHERE rule_id='high_speed';"
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "DELETE FROM public.alert_rules WHERE rule_id='high_speed';"
docker compose -p aerowatch-recette logs --tail 30 flink-taskmanager
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "INSERT INTO public.alert_rules(rule_id,threshold_mps) VALUES ('high_speed',250) ON CONFLICT (rule_id) DO UPDATE SET threshold_mps=EXCLUDED.threshold_mps;"
```

Attendu dans Flink UI : job RUNNING et checkpoints COMPLETED, aucune exception de désérialisation au DELETE. Pour le scénario déjà exécuté, les décisions à 230 m/s sont ALERT (220), OK (250), RULE_UNAVAILABLE (règle supprimée). Journal conservé dans evidence/final/integration.log.

### Vérifier un checkpoint réel

```powershell
$job = (Invoke-RestMethod http://localhost:8081/jobs/overview).jobs | Where-Object state -eq RUNNING | Select-Object -First 1
$cp = (Invoke-RestMethod "http://localhost:8081/jobs/$($job.jid)/checkpoints").latest.completed
$cp | ConvertTo-Json -Depth 12
docker compose -p aerowatch-recette exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group aerowatch-flink-v2-observations
```

La restauration suivante interrompt volontairement le job actif, puis le soumet à nouveau depuis son dernier checkpoint externe. Ne l'exécuter que pour démontrer une reprise, lorsque le JAR final est toujours présent dans le JobManager courant.

```powershell
docker compose -p aerowatch-recette exec -T flink-jobmanager flink cancel $job.jid
docker compose -p aerowatch-recette exec -T flink-jobmanager flink run -d -s $cp.external_path -c SpeedAlerts /tmp/aerowatch-sprint1.jar
Invoke-RestMethod http://localhost:8081/jobs/overview | ConvertTo-Json -Depth 8
```

Pour consulter les résultats réels, utiliser aviation.* au lieu de sprint1.final.* dans les commandes Kafka et data/delta/bronze/flink_events au lieu de data/delta/test/sprint1_final/flink_results dans les requêtes Delta. Le fichier de preuve production_observations_group.txt présente le groupe à offset 89, lag 0.


## Redémarrage local après arrêt de Docker Desktop

Les conteneurs existants conservent leur configuration. Démarrer Docker Desktop, attendre que docker info réponde, puis lancer les services retenus :

```powershell
docker compose -p aerowatch-recette start kafka postgres connect flink-jobmanager flink-taskmanager spark-flink-results
docker compose -p aerowatch-recette start spark-stream
docker compose -p aerowatch-recette ps
```

Si le JobManager n'a plus de job actif après redémarrage, le dernier checkpoint externe reste sur le disque. Sélectionner le checkpoint complet de production le plus récent, puis vérifier le hash et soumettre le JAR final :

```powershell
$checkpoint = Get-ChildItem checkpoints\flink\production -Directory | ForEach-Object { Get-ChildItem $_.FullName -Directory -Filter 'chk-*' } | Where-Object { Test-Path (Join-Path $_.FullName '_metadata') } | Sort-Object LastWriteTime -Descending | Select-Object -First 1
$relative = $checkpoint.FullName.Substring((Resolve-Path checkpoints\flink).Path.Length).Replace('\','/')
$restore = "file:///opt/flink/state$relative"
Get-FileHash flink\target\sprint1\speed-alerts-1.0.jar -Algorithm SHA256
docker compose -p aerowatch-recette cp flink/target/sprint1/speed-alerts-1.0.jar flink-jobmanager:/tmp/aerowatch-sprint1.jar
docker compose -p aerowatch-recette exec -T flink-jobmanager sha256sum /tmp/aerowatch-sprint1.jar
docker compose -p aerowatch-recette exec -T flink-jobmanager flink run -d -s $restore -c SpeedAlerts /tmp/aerowatch-sprint1.jar
```

Vérifier impérativement l'absence de job actif avant cette soumission, et la correspondance du hash avec evidence/final/jar_hash.json. Les exports de la recette ne nécessitent pas de nouvel appel OpenSky.

## Volumes réels vérifiés

La lecture indépendante de Delta confirme 85 enrichis (64 OK et 21 ALERT), 21 alertes, 74 fenêtres et 3 DLQ LATE_EVENT, sans ID nul ni doublon. Tous les résultats ont data_origin=raw_topic. Le groupe Flink a consommé jusqu'à l'offset 89. Le seuil actuel est 250 m/s. Pour afficher les résultats réels dans Spark SQL :

```sql
SELECT decision, count(*) FROM delta.`/app/data/delta/bronze/flink_events/enriched` GROUP BY decision;
SELECT event_id, icao24, speed_mps, threshold_mps FROM delta.`/app/data/delta/bronze/flink_events/alerts` ORDER BY position_time;
SELECT window_minutes, zone, position_count, distinct_aircraft FROM delta.`/app/data/delta/bronze/flink_events/traffic_windows` ORDER BY window_start_ms, window_minutes;
SELECT reason, count(*) FROM delta.`/app/data/delta/bronze/flink_events/dlq` GROUP BY reason;
```
