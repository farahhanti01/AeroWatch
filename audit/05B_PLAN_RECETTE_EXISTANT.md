# AeroWatch · 05B · Plan de recette du travail existant

**Plan uniquement, à exécuter après validation de l'étape 2.** Aucun test du plan réalisé à cette étape. Révision `3df57ab`. [Guide de reprise](../Guide_reprise_AeroWatch.md), [audit technique](01_AUDIT_TECHNIQUE.md), [matrice CDC](04_MATRICE_CONFORMITE_CDC.md). Les commandes sont proposées pour PowerShell à la racine du dépôt, et devront être adaptées aux accès effectivement disponibles à l'étape 3.

## Convention de recette

Pour chaque test, enregistrer date UTC, commit, service et versions, entrées ou empreintes, commande, sortie/exit code, valeurs attendues et observées, preuves et verdict. PASS si le critère local est rempli. FAIL si les prérequis sont satisfaits et que le résultat diverge. BLOCKED si moteur, réseau, données, accès ou outillage empêchent d'atteindre le test. Un PASS sur une fonctionnalité partielle ne valide pas l'ensemble du cahier des charges. Les résultats annoncés le 29 novembre et le 6 décembre dans le guide servent de référence historique.

Les jobs existants écrivent sous data/delta et checkpoints (ignorés). Avant R02, relever les données déjà présentes et préserver les données d'une éventuelle exécution antérieure. Si besoin, utiliser une copie de recette non suivie hors du dépôt de travail, avec le même commit et le même Compose. Aucun nettoyage, suppression de volume, reset du checkpoint, modification de sources ou écrasement d'un état préexistant sans accord. Les tests sont regroupés pour limiter les services simultanés. Démarrer seulement les services requis à l'étape de recette, attendre leur disponibilité, puis les arrêter si inutiles. Ne pas exécuter deux lecteurs Spark partageant un checkpoint. Prévoir les ressources et accès aux images/dépendances avant de lancer un service; aucune ressource payante.

Variables communes du guide (R02, R04, R06–09). Ces commandes ne sont exécutées qu'à l'étape 3.

```powershell
$deltaPackage = 'io.delta:delta-spark_2.12:3.2.0'
$sparkCommon = @('--master','local[2]','--conf','spark.jars.ivy=/tmp/.ivy2',
 '--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension',
 '--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog',
 '--conf','spark.sql.session.timeZone=UTC')
# SQL ponctuel pour lire les tables Delta
function Invoke-AeroSql([string]$query) {
  docker compose run --rm --entrypoint /opt/spark/bin/spark-sql spark @sparkCommon --packages $deltaPackage -e $query
}
```

## R00 · Environnement Docker Desktop / WSL2

Objectif : rendre possible la recette locale. Prérequis Windows 11, Docker Desktop installé et backend démarré à l'étape 3, terminal avec droits nécessaires. Entrées : dépôt et ressources machine.

```powershell
git status --short --branch
git rev-parse HEAD main mohammed
wsl --status
wsl -l -v
docker version
docker info --format '{{.ServerVersion}} {{.MemTotal}}'
docker compose version
docker compose config --quiet
docker compose config --services
python --version
java -version
mvn -v
```

Attendu : branche mohammed et référence conservée, Docker serveur joignable, backend WSL2 utilisable, onze services listés, Python ≥3.11 et versions Java/Maven connues. Conserver sorties expurgées de secrets, version backend et allocation mémoire. PASS si moteur/WSL2/Compose opérationnels et CLI nécessaires présents; FAIL si disponible mais configuration invalide; BLOCKED si accès refusé, backend absent ou droits insuffisants. L'étape 0 avait observé pipe inaccessible et Wsl/E_ACCESSDENIED, sans conclure sur l'état actuel.

## R01 · Références, accès et périmètre

Objectif : établir les préconditions documentaires et les accès gratuits. Prérequis documents d'équipe et confirmation du professeur, éventuel compte Trial. Entrées : fiche sujet, répartition, date des jalons, sources CSV et licences, disponibilités OpenSky/Power BI/Fabric, critères d'équivalence BI.

Commandes envisagées : `git log --all --oneline`, `git shortlog -sn --all`, `Get-ChildItem -LiteralPath docs,audit`. Consultation humaine de la fiche, des contributions, des conditions Trial (éligibilité, durée, capacités, restrictions, gratuité) si compte disponible et autorisation à l'étape 3; aucune activation payante. Attendu : preuves datées et décisions documentées; preuve = fiche validée, captures sans identifiants, confirmation accès/périmètre et licences. PASS pour chaque précondition confirmée; FAIL si contradiction confirmée (ex. solution payante seule); BLOCKED si accès ou validation humaine indisponible. Fabric non disponible laisse ouverte la voie locale prévue. Le statut des documents finaux sera suivi séparément.

## R02 · Batch historique

Objectif : vérifier lecture CSV, provenance, nombre de lignes et mode overwrite. Prérequis R00 et image Spark / paquet Delta accessibles, état de recette isolé. Entrée CSV suivi (267 520 lignes vérifiées).

```powershell
Get-FileHash data/samples/opensky_aviation_dataset.csv
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/ingestion/batch/load_opensky_history.py
Invoke-AeroSql 'DESCRIBE TABLE delta.`/app/data/delta/bronze/opensky_history`'
Invoke-AeroSql 'SELECT count(*), count(source_file), count(ingested_at) FROM delta.`/app/data/delta/bronze/opensky_history`'
Invoke-AeroSql 'DESCRIBE HISTORY delta.`/app/data/delta/bronze/opensky_history`'
```

Rejouer même CSV dans état isolé et comparer comptes et contenu métier (colonnes CSV); timestamps d'ingestion et versions Delta peuvent changer. Attendu 267 520 lignes, métadonnées non nulles, six champs bruts en chaînes et une nouvelle version overwrite sans cumul. Preuves empreinte CSV, logs, schéma, versions, requêtes et compteurs. PASS si les deux lectures concordent; FAIL si écart de contenu, provenance ou cumul; BLOCKED si image/paquet/CSV ou droits indisponibles. Le nombre de Parquet du guide est une référence, pas une obligation.

## R03 · Collecte OpenSky et Kafka

Objectif : suivre une observation, la cadence, le topic, la livraison et le fichier live. Prérequis R00, Kafka et image collector, accès OpenSky autorisé et quota suffisant pour un cycle (ou réponse de fixture locale compatible via OPENSKY_URL si réseau bloqué). Entrée observation réelle disponible, relever timestamp et ICAO24 sans publier de secret. Le guide donne bbox Maroc. Une fixture locale ou message manuel valide seulement le segment correspondant, à identifier comme synthétique.

```powershell
docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.raw --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic opensky.states.raw
$env:OPENSKY_INTERVAL_SECONDS = '300'
docker compose up -d collector
docker compose logs --tail=40 collector
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw --from-beginning --max-messages 1 --timeout-ms 15000 --property print.partition=true --property print.offset=true
Get-Content -Raw data/delta/live/positions.json | ConvertFrom-Json
```

Sur topic déjà alimenté, repérer le message du cycle observé plutôt que le premier historique; utiliser consumer lancé avant le cycle ou offsets de début/fin. Attendu message JSON time/state, timestamp Kafka/partition/offset, confirmations et fichier live après cycle complet, cadence approximative intervalle + traitement. Conserver logs, payload anonymisé pour rapport si nécessaire, description topic, timestamps, métadonnées fichier. PASS si chemin réel et cycle confirmés; FAIL si source valide mais publication/JSON échoue; BLOCKED si API inaccessible, quota ou aucune observation disponible (noter éventuel PASS partiel fixture). Tester erreurs/absence de données uniquement via fixture contrôlée, sans provoquer volontairement de surcharge API.

## R04 · Spark streaming et reprise du checkpoint

Objectif : vérifier traçabilité Kafka → Bronze et absence de duplication des offsets à entrée figée. Prérequis R03, Delta/paquet Kafka accessibles, un seul lecteur, table/checkpoint préservés. Entrées : lot Kafka borné, offsets début/fin et observation identifiée.

```powershell
docker compose up -d spark-stream
docker compose logs --tail=60 spark-stream
Invoke-AeroSql 'SELECT topic, partition, offset, payload, kafka_timestamp, ingested_at FROM delta.`/app/data/delta/bronze/opensky_stream` ORDER BY partition, offset DESC LIMIT 10'
docker compose stop collector
# Attendre rattrapage Spark, puis arrêter le seul lecteur.
docker compose stop spark-stream
Invoke-AeroSql 'SELECT count(*) FROM delta.`/app/data/delta/bronze/opensky_stream`'
Invoke-AeroSql 'SELECT topic,partition,offset,count(*) n FROM delta.`/app/data/delta/bronze/opensky_stream` GROUP BY topic,partition,offset HAVING n>1'
Invoke-AeroSql 'DESCRIBE HISTORY delta.`/app/data/delta/bronze/opensky_stream`'
Get-ChildItem checkpoints/opensky_stream
docker compose start spark-stream
docker compose logs --tail=60 spark-stream
# Sans nouveau message : relire les mêmes trois requêtes.
docker compose stop spark-stream
```

Attendu : observation tracée par topic/partition/offset, nombre stable et aucune répétition d'offset à Kafka figé, reprise du même checkpoint. Tester ensuite un nouveau message contrôlé et vérifier progression +1 sans relecture complète si état de recette isolé. Preuves versions, offsets initial/final, comptes, extrait logs et chemin checkpoint. PASS si compte stable et progression du nouveau message; FAIL si duplication/perte constatée malgré prérequis; BLOCKED si messages expirés, package/stockage inaccessible ou checkpoint incompatible. Préserver table et checkpoint ensemble, ne jamais simuler perte en détruisant un état préexistant.

## R05 · CDC et règle dynamique Flink

Objectif : prouver chaîne PostgreSQL→Debezium→Kafka→Flink et changement de seuil au même JobID. Prérequis R00, services Kafka/PostgreSQL/Connect/JM/TM, JAR présent, topic test distinct et base isolée. Entrées high_speed, vitesses 230 et seuils 220/250 du guide. Résultat historique du guide à reproduire.

```powershell
docker compose up -d kafka postgres connect
docker compose exec postgres psql -U aerowatch -d aerowatch
# Dans psql, exécuter DDL et INSERT du guide L212–226, puis SELECT et SHOW wal_level.
# Enregistrer le connecteur via le bloc REST exact du guide L228–251,
# en saisissant le mot de passe à l'invite et sans journaliser le JSON de config.
Invoke-RestMethod http://localhost:8083/connectors/alert-rules/status | ConvertTo-Json -Depth 10
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.alert-test --partitions 1 --replication-factor 1
docker compose up -d flink-jobmanager flink-taskmanager
Invoke-RestMethod http://localhost:8081/overview
Get-FileHash flink/target/speed-alerts-1.0.jar
docker compose cp ./flink/target/speed-alerts-1.0.jar flink-jobmanager:/tmp/speed-alerts.jar
# Si aucun job équivalent actif :
docker compose exec flink-jobmanager flink run -d -m flink-jobmanager:8081 -c SpeedAlerts /tmp/speed-alerts.jar
docker compose exec postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 220 WHERE rule_id = 'high_speed';"
docker compose logs --tail=40 flink-taskmanager
# Attendre REGLE ACTIVE 220, puis :
$test = '{"state":["a0e001","TEST01","Morocco",null,null,null,null,null,false,230.0]}'
$test | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
docker compose logs --tail=40 flink-taskmanager
docker compose exec postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 250 WHERE rule_id = 'high_speed';"
# Attendre REGLE ACTIVE 250 avant deuxième envoi.
$test | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
docker compose logs --tail=40 flink-taskmanager
Invoke-RestMethod http://localhost:8081/jobs/overview
```

Observer topic `aerowatch.public.alert_rules` avec console consumer (commande du guide L255–260), repérer les nouveaux événements par offset et `payload.after.threshold_mps`. Attendu ALERTE puis OK avec même JobID et Connect RUNNING. Conserver statut, extraits CDC, logs horodatés, JobID et empreinte JAR. PASS si changement dynamique, FAIL si seuil ou décision divergent malgré CDC reçu et job actif, BLOCKED si environnement/connector/JAR non utilisable. Les classes diffèrent des JAR (audit 01) : distinguer test du binaire livré de correspondance exacte aux sources. Si reconstruction nécessaire, la prévoir dans une copie isolée après validation, sans modifier target suivi. Sous-tests isolés : égalité → OK, insertion, suppression (comportement actuel conserve seuil), JSON malformé (risque d'échec), restart (état non garanti). Pour chacun consigner comportement et comparer exigences sans confondre limites connues et échec du scénario principal. Restaurer seuil de recette après essai.

## R06 · Silver, quarantaine et Great Expectations

Objectif : vérifier transformations, deux quarantaines et neuf attentes. Prérequis R02/R04, deux Bronze figées, image Airflow avec GX selon Dockerfile ou environnement du guide. Entrée flux non vide avec au moins une observation valide.

```powershell
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_history_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_stream_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/test_opensky_quarantine.py
# Dans Airflow déjà construit à l'étape 3, même commande que le DAG :
docker compose exec airflow sh -c 'PYTHONPATH=/home/airflow/spark-python /opt/spark/bin/spark-submit --master local[2] --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog /app/lakehouse/validate_opensky_silver.py'
Invoke-AeroSql 'SELECT count(*) FROM delta.`/app/data/delta/test/quarantine_check/silver`'
Invoke-AeroSql 'SELECT latitude,motif_rejet FROM delta.`/app/data/delta/test/quarantine_check/rejets`'
```

Relire chaque Silver source et sa quarantaine, comparer les totaux à la Bronze correspondante, relever motifs et clés. Attendu neuf attentes OK, latitude 95 détectée et 0 acceptée/1 rejetée dans tables d'essai si fixture d'entrée valide. Vérifier la lecture des quatre identifiants/temps/coordonnées non nuls et les plages. Conserver schémas, counts, motifs et logs GX. PASS si résultats attendus, FAIL si contrôles non concordants; BLOCKED si Bronze flux vide ou GX non disponible. Le test existant duplique filtres, donc PASS n'atteste pas l'exhaustivité des violations GX en quarantaine.

## R07 · Réconciliation et unicité

Objectif : contrôler priorité flux, absence de double comptage et collision synthétique. Prérequis R06, historique non vide, deux Silver source. Entrées clés et offsets disponibles, fixture intégrée.

```powershell
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_silver.py --test-reconciliation
Invoke-AeroSql 'SELECT icao24, position_time, count(*) n FROM delta.`/app/data/delta/silver/opensky_observations` GROUP BY icao24, position_time HAVING n>1'
Invoke-AeroSql 'SELECT source,count(*) FROM delta.`/app/data/delta/silver/opensky_observations` GROUP BY source'
```

Comparer par SQL indépendant les clés communes batch/flux et vérifier la ligne flux conservée; vérifier les 267 280 clés historiques vérifiées hors recouvrement/rejets et le total correspondant à l'union de clés projetées et valides. Le volume du guide (267 305) dépendait de 25 messages spécifiques. Conserver stdout du test, compteurs et liste de collisions si présente. PASS si test synthétique réussi, aucune clé répétée et union de clés concordante; FAIL sur double comptage ou priorité incorrecte; BLOCKED si source/table absente. Cas complémentaires à exécuter sur données de recette isolées : majuscules/espaces, même clé avec offsets différents, partitions et offsets égaux, conflit historique. Qualifier séparément les limites déjà identifiées dans CDC-27/62/63 et F04.

## R08 · Deux exécutions Airflow à Bronze figée

Objectif : reproduire les neuf tâches et la stabilité des données métier. Prérequis R04, R06/R07, suffisamment de segments complets pour ML (≥4 train et ≥2 test selon script), droits image Airflow et Spark, date UTC d'export avec données. Entrées deux versions Bronze figées.

```powershell
docker compose stop collector spark-stream
# S'assurer que tout autre producteur/chargement Bronze est arrêté.
Invoke-AeroSql 'DESCRIBE HISTORY delta.`/app/data/delta/bronze/opensky_history`'
Invoke-AeroSql 'DESCRIBE HISTORY delta.`/app/data/delta/bronze/opensky_stream`'
Remove-Item Env:AEROWATCH_DAG_SCHEDULE -ErrorAction SilentlyContinue
docker compose up -d --build airflow
Invoke-RestMethod http://127.0.0.1:8082/health
docker compose exec airflow airflow dags list
# Choisir une date UTC présente dans Silver et conserver jour_export identique.
$jour = 'AAAA-MM-JJ'
$runConf = @{jour_export=$jour} | ConvertTo-Json -Compress
docker compose exec airflow airflow dags trigger aerowatch_lakehouse --run-id recette-stable-1 --conf $runConf
docker compose exec airflow airflow dags list-runs -d aerowatch_lakehouse
docker compose exec airflow airflow tasks states-for-dag-run aerowatch_lakehouse recette-stable-1
```

La valeur AAAA-MM-JJ est un placeholder, à remplacer avant commande par la date réelle sélectionnée; vérifier le passage de JSON via PowerShell ou déclencher via UI avec paramètre jour_export. Attendre un état terminal du run 1 et collecter les neuf logs dans l'UI. Relever version et compteurs des deux Bronze, total et doublons Silver, bilan GX, KPI Gold sur date/zone fixées, scores si disponibles, JSON exporté et run MLflow. Refaire les DESCRIBE HISTORY avant run 2, mêmes entrées et même date.

```powershell
docker compose exec airflow airflow dags trigger aerowatch_lakehouse --run-id recette-stable-2 --conf $runConf
docker compose exec airflow airflow dags list-runs -d aerowatch_lakehouse
docker compose exec airflow airflow tasks states-for-dag-run aerowatch_lakehouse recette-stable-2
```

Après état terminal, refaire compteurs R07/R09 et historique Bronze. Attendu deux états success, 9 tâches sur 9, mêmes versions Bronze avant/après, même total Silver, zéro doublon, même bilan GX, même KPI, date identique. Nouvelles versions des sorties et run IDs MLflow sont normaux; comparer données métier. Preuves 2 run IDs, logs/timestamps, versions, tableau avant/après et captures. PASS si tous les critères remplis; FAIL si run échoue pour erreur du code malgré données adéquates ou compteurs divergent; BLOCKED si accès Docker/paquets, données insuffisantes, versions Bronze modifiées pendant expérience (refaire sur état stable). Ne pas masquer un échec ML en changeant le DAG. Le run du guide du 6 décembre n'est pas une preuve de ce test.

## R09 · KPI Gold

Objectif : vérifier les deux agrégats et leurs grains, comparés à SQL indépendant. Prérequis Silver validée et scripts Gold ou R08 réussi. Entrées date UTC, une heure et une cellule contenant observations; inclure des données avec et sans vitesse.

```powershell
# Si vérification autonome hors DAG :
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_gold.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_gold_zones.py
Invoke-AeroSql 'SELECT * FROM delta.`/app/data/delta/gold/opensky_hourly_kpis` ORDER BY heure_utc LIMIT 5'
Invoke-AeroSql 'SELECT * FROM delta.`/app/data/delta/gold/opensky_hourly_zone_kpis` ORDER BY heure_utc LIMIT 5'
Invoke-AeroSql 'SELECT date_trunc("HOUR",position_at) heure,count(*) positions,count(DISTINCT icao24) appareils,count(vitesse_m_s) avec_vitesse,round(avg(vitesse_m_s),2) vitesse FROM delta.`/app/data/delta/silver/opensky_observations` GROUP BY date_trunc("HOUR",position_at) ORDER BY heure LIMIT 5'
```

Requête indépendante par heure et cellule avec FLOOR(lat), FLOOR(lon) sur Silver, même périmètre et date. Comparer nombre positions, ICAO24 distincts, présence vitesse, moyenne et nulls; contrôler somme des positions versus Silver, unicité des grains, distincts journaliers calculés directement (pas somme des distincts horaires), coordonnées négatives. Preuves SQL exactes, résultats, version Gold et date UTC. PASS si valeurs identiques et schémas attendus; FAIL sur écart; BLOCKED si Gold/Silver indisponibles. Distribution altitude/densité/alertes absentes relèvent de F04.

## R10 · Segments, K-means et tracking MLflow

Objectif : vérifier ML existant avec données suffisantes, séparation temporelle, scores et run. Prérequis R07, image Airflow disponible (MLflow et Spark), flux apportant plusieurs relevés complets sur plusieurs périodes. Entrée Silver avec vitesse/altitude/cap réellement renseignés et dates distinctes.

```powershell
# Si autonome hors DAG :
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_trajectory_segments.py
Invoke-AeroSql 'SELECT count(*) total, count(CASE WHEN vitesse_moyenne_m_s IS NOT NULL AND altitude_moyenne_m IS NOT NULL AND variation_altitude_m IS NOT NULL AND variation_cap_deg IS NOT NULL THEN 1 END) complets FROM delta.`/app/data/delta/gold/opensky_trajectory_segments`'
docker compose exec airflow sh -c 'PYTHONPATH=/home/airflow/spark-python /opt/spark/bin/spark-submit --master local[2] --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog /app/lakehouse/train_opensky_kmeans.py'
Invoke-AeroSql 'SELECT icao24,debut_utc,fin_utc,prediction,score_atypicite FROM delta.`/app/data/delta/gold/opensky_trajectory_scores` ORDER BY score_atypicite DESC LIMIT 10'
Get-ChildItem data/mlflow -Recurse -File | Select-Object FullName
```

Relire run ID et fichiers params/metrics du tracking local, contrôler k, seed, variables, cutoff, volume, ≥4 train/≥2 test, groupes, silhouettes (test conditionnel à plusieurs groupes), scores non négatifs et dates test. Vérifier manuellement une paire de positions pour features et cap circulaire, comparer à distance centre si centres consultables sans modifier code. Conserver logs, identifiant run, paramètres, métriques, schéma et top scores, date et versions Delta. PASS si entraînement et scoring réussis, MLflow cohérent, séparation temporelle vérifiable et silhouette documentée (indiquer si test non calculable); FAIL si données suffisantes mais erreurs/score incohérent; BLOCKED si volume insuffisant, MLflow ou dépendances indisponibles. Stabilité temporelle et anomalies étiquetées restent F05, distinct de ce test.

## R11 · Gold, export JSON et interface

Objectif : vérifier fidélité du rendu snapshot et live, date et périmètre. Prérequis R08/R09, JSON snapshot généré, Python hôte et navigateur, Leaflet/tuiles si accès réseau à l'étape 3. Entrées date d'export, KPI horaire et identifiant appareil; pour live, R03 et fichier récent.

```powershell
$dashboard = Get-Content -Raw data/delta/exports/dashboard.json | ConvertFrom-Json
$dashboard.day
$dashboard.summary
$dashboard.hourly | Format-Table
$dashboard.segment_atypique
python -m http.server 8765 --bind 127.0.0.1
# Autre terminal/navigateur : http://127.0.0.1:8765/web/
```

Comparer date UTC, total positions, distincts journaliers, dernière position et au moins un distinct horaire à SQL R09. Vérifier recherche, sélection, détails, tracé, données manquantes et segment noté si la date est couverte. Cocher Positions récentes et contrôler fichier live, statut et changement après un cycle (15 s de polling après publication); KPI journalier doit rester celui du snapshot. Conserver JSON, requêtes Gold, screenshots, timestamps et observation sélectionnée. PASS si champs communs concordent et mode live conforme; FAIL si des données valides sont affichées de manière incohérente; BLOCKED si JSON absent, navigateur/ressources indisponibles. Séparer résultats carte live et snapshot; le test ne valide pas Power BI.

## R12 · Prometheus et quatre panneaux Grafana

Objectif : vérifier la collecte réelle et les quatre séries. Prérequis R00/R03/R06, collector actif, compteur stream_rejects.txt et Prometheus/Grafana. Entrées au moins une publication non vide, historique de 15 min pour débit, compteur de rejets et éventuel cycle erreur observé.

```powershell
docker compose up -d prometheus grafana
Invoke-RestMethod http://127.0.0.1:9090/api/v1/targets
# Interroger la source locale avec URL encodée :
$queries = @('60 * rate(aerowatch_messages_confirmes_total[15m])',
 'time() - (aerowatch_derniere_publication_timestamp_seconds > 0)',
 'aerowatch_erreurs_collecte_total',
 'aerowatch_rejets_silver')
foreach ($query in $queries) {
  $url = 'http://127.0.0.1:9090/api/v1/query?query=' + [uri]::EscapeDataString($query)
  Invoke-RestMethod $url | ConvertTo-Json -Depth 10
}
Get-Content data/delta/exports/stream_rejects.txt
```

Dans Grafana http://127.0.0.1:3000, définir source Prometheus depuis le conteneur `http://prometheus:9090`, importer monitoring/aerowatch-grafana.json, sélectionner source et période. Attendu target collector UP, débit observable lors de trafic, fraîcheur croissante puis réinitialisée après publication non vide, erreurs cumulatives (zéro valide sans erreur) et rejets égaux au fichier. Conserver capture des quatre panneaux, résultats PromQL et targets, logs du cycle et compte de rejets, en masquant identifiants. PASS si les quatre séries cohérentes; FAIL si cible accessible mais métrique instrumentée absente/incohérente après prérequis établis; BLOCKED si absence de trafic, scrape, droits ou période insuffisante. Ne pas générer une erreur en sollicitant abusivement l'API. Si nécessaire simuler erreur via fixture locale isolée. Ce test est limité aux quatre métriques actuelles.

## R13 · Mesure de mémoire sur Windows 11, 16 Go

Objectif : mesurer consommation au repos et aux pics de traitements. Prérequis R00, services requis pour chaque scénario, suffisamment de données pour ML. Entrées scénarios batch, Kafka/collector/Spark-stream, CDC/Flink, Airflow/ML/export, monitoring et scénario simultané maîtrisé.

```powershell
Get-CimInstance Win32_OperatingSystem | Select-Object TotalVisibleMemorySize,FreePhysicalMemory
docker info --format '{{.MemTotal}}'
docker compose ps
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}'
Get-Process -Name 'vmmemWSL','Docker Desktop','com.docker.backend' -ErrorAction SilentlyContinue | Select-Object ProcessName,WorkingSet64,CPU
```

Échantillonner régulièrement (5–10 s) sur cycles, pendant soumissions et pics ML, puis relever `docker inspect --format '{{.State.OOMKilled}} {{.State.ExitCode}}' <container>` pour conteneurs arrêtés. Associer chaque mesure à un scénario et à la mémoire allouée au backend. Comparer aux ordres de grandeur de l'audit 01, sans en faire des limites fixes. Preuves séries horodatées, pic par service, total WSL/Windows, durée, états et logs. PASS si scénario existant prévu s'achève sans OOM ni épuisement de mémoire observable, avec capacité résiduelle documentée; FAIL si OOM ou saturation empêche un scénario malgré ressources disponibles; BLOCKED si permission de mesure insuffisante ou scénario amont bloqué. Les essais simultanés supplémentaires sont à limiter selon les mesures préalables. Ne pas changer allocation Docker ou WSL sans décision à l'étape 3.

## R14 · Gouvernance, sécurité et traçabilité de base

Objectif : vérifier les contrôles réellement présents, sans divulgation de secrets. Prérequis dépôt et images locales pour vérification runtime, documentation disponible. Entrées chemins tables, versions et comptes rendus des tests.

```powershell
git ls-files
git status --short --branch
git check-ignore .env data/delta checkpoints data/mlflow
docker compose ps
```

Comparer le catalogue de l'audit 01 à schémas DESCRIBE et versions observées; vérifier endpoints loopback, configurations d'accès sans afficher le mot de passe, politique d'accès et corpus de données. Preuves catalogue complété, inventaire de présence de secrets avec chemin/ligne uniquement (jamais valeurs), revue de droits et rétention, état des livrables. PASS pour contrôle spécifique s'il est prouvé, FAIL si exigence absente/contredite (secret suivi, absence politique explicite à noter), BLOCKED si accès ou validation humaine indisponible. Le contrôle de gouvernance complet reste F09.

## R15 · Scénario local et synthèse

Objectif : démontrer le parcours existant de bout en bout et conserver états, résultats et limites pour comparaison. Prérequis R00–14, services disponibles, jeu stable puis flux réel ou fixture clairement identifiée, accès web. Entrées référence observation, date UTC d'export, règle et KPI retenus. Réutiliser les commandes de R02–12 dans l'ordre, de manière séquentielle si mémoire limitée. Les preuves d'un parcours continu et celles de scénarios séparés doivent être identifiées. Utiliser `docker compose ps`, `docker compose logs --tail=100 <service>`, `git diff --exit-code HEAD`, `git rev-parse HEAD main mohammed`. Arrêter les seuls services démarrés pour recette lorsqu'ils ne sont plus requis, sans supprimer volumes ni tables.

Attendu : observation suivie source→Kafka→Bronze→Silver→Gold→JSON/web (selon grains), CDC→décision logs distinctement, neuf tâches, MLflow et monitoring. Preuves chronologie, captures, outputs, identifiants et versions. PASS si le scénario existant décrit est reproduit avec preuves; FAIL si une étape diverge avec prérequis valides; BLOCKED si un prérequis critique empêche le parcours. Le chemin Flink→Delta, Power BI et autres écarts identifiés ne sont pas démontrables par les fonctionnalités présentes; noter le statut de conformité séparément. Les preuves académiques (rapport, diapositives et fiches individuelles) seront finalisées ultérieurement.

## Correspondance avec validations futures de la matrice

Les codes F désignent des critères à vérifier uniquement si des travaux sont décidés après la recette du socle. Ce tableau sert à rendre les exigences de la matrice testables sans introduire de backlog ni exécuter ces tests pendant les prochaines vérifications de l'existant.

| Code | Périmètre et préconditions | Entrées, commandes envisagées et preuve | Critère de validation ultérieure |
| --- | --- | --- | --- |
| F01 | METAR/OurAirports et disponibilité météo, sources autorisées | Lire fixtures METAR et CSV référentiel, console Kafka, requêtes SQL sur Silver enrichie, comparer correspondances attendues. Les commandes des futurs collecteurs restent à définir. | PASS si sources et jointures spatio-temporelles traçables; FAIL si cas valide manquant; BLOCKED si source/accessibilité non disponible. |
| F02 | Contrats topics, zones CDC, quotas/retry | Fixtures HTTP erreur/429, SQL INSERT/UPDATE/DELETE zones/règles en base d'essai, consommateur Kafka, logs. | PASS si politiques convenues et événements exacts; FAIL sur divergence; BLOCKED si contrat ou source non défini. |
| F03 | Flink→stockage, sorties enrichies/alertes/DLQ, 5/15/60 min et restauration | Publier fixtures horodatées, tardives, dupliquées et invalides; relever watermark, offset, outputs Kafka et Delta, redémarrer job isolé. Si C, consigner accès Trial et résultat Eventstreams. | PASS si sortie et fenêtres cohérentes, invalides traçables, reprise correcte; FAIL sur erreur ou perte; BLOCKED si architecture/connecteur ou accès non disponible. |
| F04 | Schémas/qualité, modèle dimensionnel/cube, fenêtres de réconciliation | Fixtures type incorrect et collision, requêtes de schéma, intégrité des clés, faits et dimensions, distributions/densité/alertes; conserver résultats et motifs. | PASS si contrat et KPI convenus validés; FAIL sur écart; BLOCKED si schémas/grains ou données indisponibles. |
| F05 | Features, stabilité et anomalies synthétiques | Corpus labelisé et plusieurs périodes; entraîner et comparer silhouette, profils et scores; vérifier modèle/artefacts si exigence facultative retenue. | PASS si protocole d'évaluation validé et résultats documentés; FAIL sur violation du protocole; BLOCKED si corpus/critères non définis ou données insuffisantes. |
| F06 | Orchestration batch complète | Airflow trigger, logs et versions entrée/sortie, interruption contrôlée et reprise. | PASS si chargement et toutes étapes orchestrés selon contrat; FAIL sur perte/cohérence; BLOCKED si intégration non disponible. |
| F07 | Power BI ou équivalence approuvée | Import/connexion gratuite selon accès, requêtes Gold par date/zone, captures KPI/courbes/cartes. | PASS si concordance et support accepté; FAIL si écarts; BLOCKED si accès gratuit ou validation pédagogique manquants. |
| F08 | Supervision étendue | PromQL et targets, événement traité, panne contrôlée, métriques Flink et quota; conserver séries. | PASS si mesures attendues et alertes/états lisibles; FAIL si séries incohérentes; BLOCKED si instrumentation inexistante. |
| F09 | Gouvernance et sécurité complètes | Catalogue/DDL, schémas versionnés, revue RBAC/TLS et rétention, contrôle secret sans valeurs, preuve RGPD. | PASS selon exigences approuvées et preuves; FAIL sur contrôle manquant; BLOCKED si accès/revue non disponible. |

Tous les résultats R et F sont à renseigner ultérieurement. L'étape 2 s'arrête à la préparation de recette.

