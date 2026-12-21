# AeroWatch · 07 · Guide de démarrage local

Projet C:\Dev\Projects\AeroWatch, branche mohammed, référence 3df57ab. Les commandes utilisent le projet Docker de recette `aerowatch-recette`, distinct des autres projets. Les données créées par les jobs se trouvent sous data/delta, checkpoints et data/mlflow, ignorés par Git. Les images, conteneurs arrêtés et volumes de recette restent disponibles. Le dossier audit/evidence contient les preuves de la recette, et un fichier de configuration runtime qui monte un cache Ivy pour accélérer les jobs Spark.

## 1. Préparer le terminal

Ouvrir PowerShell sur Windows 11. Docker Desktop doit fonctionner avec moteur Linux et backend WSL2. Sur cette machine, le moteur a été vérifié avec 7,377 Gio disponibles et 16 CPU logiques.

```powershell
Set-Location C:\Dev\Projects\AeroWatch
git status --short --branch
docker version
wsl -l -v
$dc = @('-p','aerowatch-recette','-f','compose.yaml','-f','audit/evidence/recette.runtime.yaml')
$sp = @('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy',
 '--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension',
 '--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog',
 '--conf','spark.sql.session.timeZone=UTC','--packages','io.delta:delta-spark_2.12:3.2.0')
docker compose @dc config --services
docker compose @dc ps -a
```

Copier les commandes directement dans PowerShell. La politique d'exécution Windows empêche ici le lancement direct des fichiers .ps1; aucune modification de cette politique n'est nécessaire. Les fichiers .ps1 dans evidence documentent les commandes de recette que le terminal a exécutées en ligne.

## 2. Consulter les interfaces

| Interface | URL locale | Contenu à observer |
| --- | --- | --- |
| AeroWatch | http://127.0.0.1:8765/web/ | Compteurs du jour exporté, graphique par heure, carte et trajectoires historiques; case Positions récentes pour lire positions.json. |
| Flink | http://127.0.0.1:8081/ | Job SpeedAlerts, TaskManager, slots, états du job. Décisions dans logs TaskManager. |
| Airflow | http://127.0.0.1:8082/ | DAG aerowatch_lakehouse, neuf tâches, runs manuels et logs. |
| Debezium Connect | http://127.0.0.1:8083/connectors/alert-rules/status | État connector et task. |
| Prometheus | http://127.0.0.1:9090/targets | Cibles Prometheus et collecteur (collector doit fonctionner pour UP). |
| Grafana | http://127.0.0.1:3000/d/ad2mrhp | Dashboard AeroWatch importé dans le volume de recette, quatre panneaux. Ouvrir la page d'accueil si redirection nécessaire. |
| MLflow | http://127.0.0.1:5000/ | Expérience AeroWatch - K-means trajectoires, runs, paramètres et métriques s'ils existent. |

Ces URL correspondent aux services démarrés, la carte est un serveur Python hôte. Le statut réellement observé en fin de recette est dans le rapport 06. L'authentification Airflow peut nécessiter le mot de passe de l'administrateur généré par standalone, accessible localement dans le conteneur (consulter directement, sans enregistrer dans les preuves). Grafana utilise l'authentification locale de son image lors de la création du volume, avec changement de mot de passe proposé au premier accès UI.

## 3. Commencer par la carte

Si le serveur HTTP est déjà actif, ouvrir l'URL AeroWatch directement. Sinon, dans un terminal dédié, lancer :

```powershell
python -m http.server 8765 --bind 127.0.0.1
```

Le mode snapshot utilise data/delta/exports/dashboard.json. La case Positions récentes lit data/delta/live/positions.json toutes les 15 secondes lorsque le mode est coché. Si le collecteur est arrêté, le dernier instantané reste affichable et la fraîcheur peut indiquer « Données anciennes ». Leaflet et les tuiles utilisent Internet. L'interface rend les données et les scores de la date exportée; les KPI du snapshot restent historiques même en mode live.

## 4. Batch, Kafka et streaming

Le batch écrit la table en overwrite. Les données de la recette actuelle sont déjà présentes; pour refaire le test de chargement sans écraser une table à conserver, travailler sur un espace de recette isolé.

```powershell
docker compose @dc run --rm --no-deps spark @sp /app/ingestion/batch/load_opensky_history.py
docker compose @dc run --rm --no-deps spark @sp /app/audit/evidence/verifier_delta.py batch /app/data/raw/recette-batch-verification.json
```

Le résultat attendu sur le CSV livré est 267 520 observations et des métadonnées présentes. Lire les tables Delta avec Spark SQL :

```powershell
function Invoke-AeroSql([string]$query) {
 docker compose @dc run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark @sp -e $query
}
Invoke-AeroSql 'DESCRIBE HISTORY delta.`/app/data/delta/bronze/opensky_history`'
Invoke-AeroSql 'SELECT count(*) FROM delta.`/app/data/delta/bronze/opensky_history`'
Invoke-AeroSql 'SELECT topic, partition, min(offset), max(offset), count(*) FROM delta.`/app/data/delta/bronze/opensky_stream` GROUP BY topic,partition'
```

Pour voir Kafka et les positions en temps réel, démarrer seulement Kafka/collecteur. Le collecteur appelle OpenSky toutes les 300 secondes environ. Attendre une publication réussie et arrêter si la collecte n'est plus requise.

```powershell
$env:OPENSKY_INTERVAL_SECONDS='300'
docker compose @dc up -d kafka collector
docker compose @dc logs --tail=30 collector
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic opensky.states.raw
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic opensky.states.raw
# Un message enregistré par Kafka (affichage local, ne pas diffuser)
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw --partition 0 --offset 0 --max-messages 1 --timeout-ms 15000
```

Si des nouvelles observations doivent être enregistrées dans Bronze, démarrer spark-stream en conservant le checkpoint et la table ensemble. S'assurer qu'aucun autre lecteur identique n'est actif.

```powershell
docker compose @dc up -d spark-stream
docker compose @dc logs --tail=40 spark-stream
docker compose @dc stop collector
# Attendre que Spark consomme les messages déjà présents avant de l'arrêter.
docker compose @dc stop spark-stream
```

Ne pas refaire ce démarrage pendant une comparaison Airflow à entrées figées. La lecture des checkpoints est sans écriture.

## 5. CDC et Flink

Utiliser le projet de recette, qui possède ses propres conteneurs et volumes. Démarrer Kafka, PostgreSQL, Connect et les deux services Flink si la mémoire le permet. Arrêter les jobs Spark continus et Airflow avant ce groupe de services sur la machine 16 Go.

```powershell
docker compose @dc stop spark-stream airflow
docker compose @dc up -d kafka postgres connect flink-jobmanager flink-taskmanager
Invoke-RestMethod http://127.0.0.1:8081/overview
Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/status
```

Le guide de Farah documente le DDL PostgreSQL et la création du connecteur (L204–260 de Guide_reprise_AeroWatch.md). Si le connecteur existe déjà, vérifier son statut avant d'enregistrer une nouvelle configuration. Le mot de passe local se saisit dans le bloc de configuration du guide; aucune valeur ne doit figurer dans les fichiers de preuve. Vérifier un job actif dans l'UI Flink avant toute soumission. Si aucun job équivalent n'est actif :

```powershell
docker compose @dc cp ./flink/target/speed-alerts-1.0.jar flink-jobmanager:/tmp/speed-alerts.jar
docker compose @dc exec -T flink-jobmanager flink run -d -m flink-jobmanager:8081 -c SpeedAlerts /tmp/speed-alerts.jar
docker compose @dc logs --tail=40 flink-taskmanager
```

Tester avec le message synthétique du guide, sur le topic test séparé (pas le topic brut). S'assurer que high_speed existe, que le connecteur est RUNNING et que le job lit les deux topics.

```powershell
docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 220 WHERE rule_id = 'high_speed';"
# Attendre REGLE ACTIVE : 220.0 dans les logs.
docker compose @dc logs --tail=40 flink-taskmanager
$test = '{"state":["a0e001","TEST01","Morocco",null,null,null,null,null,false,230.0]}'
$test | docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
docker compose @dc logs --tail=40 flink-taskmanager
docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 250 WHERE rule_id = 'high_speed';"
# Attendre nouvelle règle active à 250.
docker compose @dc logs --tail=40 flink-taskmanager
$test | docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
docker compose @dc logs --tail=40 flink-taskmanager
Invoke-RestMethod http://127.0.0.1:8081/jobs/overview
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic aerowatch.public.alert_rules --from-beginning --max-messages 2 --timeout-ms 15000
```

Attendu ALERTE à 220 puis OK à 250 pour vitesse 230 et même JobID. Le topic CDC déjà alimenté peut contenir d'anciens événements avant les nouveaux. Flink écrit dans les logs. Arrêter le groupe sans supprimer les volumes :

```powershell
docker compose @dc stop flink-taskmanager flink-jobmanager connect postgres
```

## 6. Silver, qualité, Gold et Airflow

Pour consulter ou refaire les transformations sur un état de recette isolé, les scripts de Farah sont les mêmes que ceux du DAG.

```powershell
Invoke-AeroSql 'SELECT source,count(*) FROM delta.`/app/data/delta/silver/opensky_observations` GROUP BY source'
Invoke-AeroSql 'SELECT icao24,position_time,count(*) n FROM delta.`/app/data/delta/silver/opensky_observations` GROUP BY icao24,position_time HAVING n>1'
Invoke-AeroSql 'SELECT * FROM delta.`/app/data/delta/gold/opensky_hourly_kpis` ORDER BY heure_utc DESC LIMIT 10'
Invoke-AeroSql 'SELECT * FROM delta.`/app/data/delta/gold/opensky_hourly_zone_kpis` ORDER BY heure_utc DESC LIMIT 10'
```

Démarrer Airflow avec le Compose original (sans le montage partagé Ivy de recette). L'image construite pour la recette est déjà disponible. Arrêter les lecteurs et producteurs avant un rejeu figé.

```powershell
docker compose -p aerowatch-recette stop collector spark-stream flink-taskmanager flink-jobmanager connect postgres kafka
$env:AEROWATCH_DAG_SCHEDULE=''
docker compose -p aerowatch-recette up -d --no-build airflow
Invoke-RestMethod http://127.0.0.1:8082/health
docker compose -p aerowatch-recette exec -T airflow airflow dags list
docker compose -p aerowatch-recette exec -T airflow airflow tasks list aerowatch_lakehouse
```

Si le conteneur doit être recréé, le cache Ivy interne peut être alimenté par copie depuis le cache de recette existant. La première tentative avec cache partagé a échoué à cause des droits. Sur les sorties générées par Spark UID 185, Airflow UID 50000 (groupe root dans l'image) avait également besoin du droit d'écriture. Les commandes runtime suivantes ont servi à préparer uniquement les répertoires de sorties générées, sans effacer de données ni modifier les sources.

```powershell
docker compose -p aerowatch-recette exec -T airflow sh -c 'mkdir -p /tmp/.ivy2 && cp -r /app/data/raw/recette-ivy/. /tmp/.ivy2/ && chmod -R u+rwX /tmp/.ivy2 && test -w /tmp/.ivy2/cache'
docker compose -p aerowatch-recette exec -T --user 0 airflow sh -c 'for d in /app/data/delta/silver /app/data/delta/quarantine /app/data/delta/gold /app/data/delta/exports; do chgrp -R 0 "$d" && chmod -R g+rwX "$d" || exit 1; done'
```

Ouvrir Airflow sur http://127.0.0.1:8082. Utiliser le compte local créé par standalone; le mot de passe se consulte directement dans le conteneur (ne pas le noter dans un rapport).

```powershell
docker compose -p aerowatch-recette exec -T airflow cat /opt/airflow/standalone_admin_password.txt
```

Lancer le DAG manuellement depuis l'UI avec jour_export = 2026-12-17, ou via le harnais de recette qui préserve le JSON et l'identifiant du DAG sous PowerShell. Choisir un nouvel identifiant de run à chaque déclenchement; ne pas lancer un autre run simultané pendant une comparaison.

```powershell
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_trigger.py visu-20261218-01 2026-12-17
docker compose -p aerowatch-recette exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state visu-20261218-01
docker compose -p aerowatch-recette exec -T airflow airflow dags list-runs -d aerowatch_lakehouse
```

Le DAG enchaîne Silver historique et flux, consolidation, validation GX, deux Gold KPI, segments, ML et export. Les logs affichent neuf attentes GX, le compte Silver, les segments complets, train/test, silhouettes si calculables et le run MLflow. Une insuffisance du jeu de test bloque l'entraînement et l'export. Pour lire la carte snapshot existante sans lancer un entraînement, ouvrir le serveur web décrit en section 3; son fichier indique sa propre date.

## 7. Supervision

```powershell
docker compose -p aerowatch-recette start prometheus grafana
Invoke-RestMethod http://127.0.0.1:9090/api/v1/targets
```

Grafana possède déjà la datasource et le dashboard importés dans le volume grafana_data. Prometheus possède les séries du 17 décembre dans le volume prometheus_data. Ouvrir Grafana sur http://127.0.0.1:3000/d/ad2mrhp et sélectionner une fenêtre absolue contenant **17 décembre 2026, 22:53–23:00 UTC** ou le jour entier. Le choix de la période est essentiel car le collecteur est arrêté et le dernier échantillon est historique. Les quatre panneaux montrent débit, âge dernière publication, erreurs et rejets. Pas besoin de rappeler OpenSky pour visualiser les preuves existantes.

```powershell
$qs=@('60 * rate(aerowatch_messages_confirmes_total[15m])',
 'time() - (aerowatch_derniere_publication_timestamp_seconds > 0)',
 'aerowatch_erreurs_collecte_total','aerowatch_rejets_silver')
foreach($q in $qs) {
 $url='http://127.0.0.1:9090/api/v1/query?time=1797548348&query='+[uri]::EscapeDataString($q)
 Invoke-RestMethod $url | ConvertTo-Json -Depth 10
}
```

## 8. Arrêt propre

```powershell
docker compose -p aerowatch-recette ps -a
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}}'
docker compose -p aerowatch-recette stop
```

Le serveur Python lancé dans un terminal s'arrête avec Ctrl+C. S'il a été démarré en arrière-plan pendant la recette, vérifier le PID et le processus correspondant avant arrêt. Les volumes, topics, checkpoint et tables de recette restent disponibles. Les services ne nécessitent pas de reconstruction systématique.

## 9. MLflow et état de recette final

Le serveur de consultation MLflow utilise l'image locale ghcr.io/mlflow/mlflow:v2.19.0, montage en lecture seule sur le tracking de l'entraînement v2.17.2. Le conteneur de consultation a été créé et fonctionne. Pour le redémarrer :

```powershell
docker start aerowatch-recette-mlflow-ui
Invoke-WebRequest -UseBasicParsing http://127.0.0.1:5000/
```

L'expérience AeroWatch - K-means trajectoires contient deux runs FINISHED : 7e91120de2714801854856f5d60dc222 et b979da888f8a429dbea8c5fa3b34f03a. Train 43, test 7, k=4, trois silhouettes d'entraînement identiques. Sept scores; la silhouette test est indisponible (un seul groupe prédit). Pour arrêter l'UI MLflow : docker stop aerowatch-recette-mlflow-ui. Le conteneur et les runs restent présents.

À la fin de la recette, Airflow, Prometheus, Grafana, MLflow UI et le serveur web sont actifs (tous HTTP 200). Airflow affiche les deux runs recette-stable-20261218-1 et -2 avec 9 tâches réussies chacun. La carte montre 88 positions / 33 appareils et 24 trajectoires; le segment le plus atypique a un score de 1,5902. Flink et Connect sont arrêtés; le test nominal seuil 220/250 est validé, mais le tombstone issu du DELETE fait échouer le job et sa reprise. Consulter les preuves R05 avant de le relancer, sans effacer les topics.
