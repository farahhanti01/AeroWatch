# Guide de reprise AeroWatch

**Équipe** · Farah HANTI, Mohammed ESSOULAIMANI et Ahmed MASBAH  
**Point de reprise** · 29 novembre 2026  
**Périmètre** · Ingestion historique, ingestion OpenSky via Kafka, préparation Silver, qualité et alertes dynamiques.

Le prochain développement est **Gold et les premiers KPI**. Les résultats ci-dessous correspondent aux essais du 29 novembre. Sur une autre machine, les volumes du flux dépendent des messages disponibles dans Kafka et du checkpoint local.

## État du projet

| Étape | Réalisation | Résultat observé |
| --- | --- | --- |
| Sprint 1 · Historique | CSV OpenSky → Spark → Delta Bronze | 267 520 observations, 2 fichiers Parquet. Table relue avec Spark. |
| Sprint 2 · Flux | API OpenSky → producteur Python → Kafka → Spark Structured Streaming → Delta Bronze | 1 message manuel et 24 du collecteur. Total de 25 après une relance de Spark avec le même checkpoint. |
| Sprint 3 · Silver | Typage, contrôles de coordonnées, union et déduplication | 267 545 lignes avant déduplication. 240 doublons exacts historiques retirés. 267 305 lignes finales, dont 25 du flux, et 0 clé répétée. |
| Sprint 3 · Qualité | Great Expectations et test de quarantaine Delta | 9 contrôles passés. Latitude 95 détectée. Test isolé : 0 ligne acceptée, 1 rejet relu avec son motif. |
| Sprint 3 · Alertes | PostgreSQL → Debezium → Kafka → Flink | Une observation à 230 m/s donne ALERTE au seuil de 220 m/s, puis OK au seuil de 250 m/s après modification à chaud. |
| Sprint 4 · Gold | À commencer | Premier KPI prévu : nombre d’appareils distincts observés par heure. |

## 1. Préparer l’environnement

Exécuter les commandes dans **PowerShell**, à la racine du dépôt [AeroWatch](https://github.com/farahhanti01/AeroWatch), avec Docker Desktop démarré. Si le dossier n’existe pas encore localement :

```powershell
git clone https://github.com/farahhanti01/AeroWatch.git
Set-Location AeroWatch
```

```powershell
git status --short --branch
docker compose version
docker info --format '{{.ServerVersion}}'
docker compose config --services
```

Récupérer la branche de l’équipe qui contient les scripts de ce guide si elle diffère de la branche initiale. Le Compose utilisé pour la démo déclare `kafka`, `collector`, `spark`, `postgres`, `connect`, `flink-jobmanager` et `flink-taskmanager`. La présence des fichiers et services sur le dépôt distant dépend des commits poussés par l’équipe.

Placer le CSV [OpenSky Aviation Dataset sur Zenodo](https://zenodo.org/records/12751775) dans `data/samples/opensky_aviation_dataset.csv`. Son en-tête est `time,icao24,lat,lon,batch_num,seq_num`. Conserver localement les données générées sous `data/delta/`, le checkpoint sous `checkpoints/` et les JAR générés sous `flink/target/`. Vérifier leur exclusion avant le commit avec `git status --short`.

### Paramètres Spark à réutiliser

Ce bloc est à définir une fois par terminal. Compose utilise `spark-submit` comme point d’entrée. Le dernier argument des commandes suivantes indique le script à exécuter.

```powershell
$deltaPackage = 'io.delta:delta-spark_2.12:3.2.0'
$kafkaPackage = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3'
$sparkCommon = @(
    '--master', 'local[2]',
    '--conf', 'spark.jars.ivy=/tmp/.ivy2',
    '--conf', 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension',
    '--conf', 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog'
)
```

## 2. Refaire le chargement historique

```powershell
Get-Content .\data\samples\opensky_aviation_dataset.csv -TotalCount 5
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/ingestion/batch/load_opensky_history.py
```

Sortie `data/delta/bronze/opensky_history/`. Vérifier le nombre d’observations relues, les colonnes `source_file` et `ingested_at`, et la présence de `_delta_log/`. Spark affiche cinq lignes d’aperçu. L’écriture en mode `overwrite` reconstruit cette table à partir du CSV.

## 3. Refaire le flux OpenSky vers Bronze

### Tester l’API et préparer Kafka

```powershell
$url = 'https://opensky-network.org/api/states/all?lamin=29&lomin=-13&lamax=36&lomax=-1'
$reponse = Invoke-RestMethod -Uri $url -TimeoutSec 30 -ErrorAction Stop
$reponse.states.Count
if ($reponse.states.Count -gt 0) { ConvertTo-Json -InputObject $reponse.states[0] }

docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.raw --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Le test manuel est facultatif. Si le bloc précédent a renvoyé au moins une observation, publier une ligne JSON dans le même terminal. Ce message s’ajoute à ceux du collecteur.

```powershell
$message = @{ time = $reponse.time; state = $reponse.states[0] } | ConvertTo-Json -Compress
$message | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw
```

### Publier avec Python et lire avec Spark

```powershell
docker compose run --rm collector
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw --from-beginning --max-messages 1 --timeout-ms 15000
docker compose run --rm spark @sparkCommon --packages "$deltaPackage,$kafkaPackage" /app/ingestion/streaming/load_opensky_stream.py
```

Le service `collector` lance `ingestion/streaming/collect_opensky.py` une fois. Comparer le nombre d’observations OpenSky au nombre de messages confirmés par Kafka. Le lecteur Spark enregistre le JSON brut et les métadonnées Kafka dans `data/delta/bronze/opensky_stream/`, puis s’arrête grâce à `availableNow`.

Relancer **uniquement** la dernière commande pour vérifier la reprise. Garder le même topic, la même table et le même checkpoint `checkpoints/opensky_stream/`. Sans nouvel envoi, le total doit rester stable. Le test initial est passé de **25 à 25**. Le compteur porte sur les messages traités. Une relance du collecteur peut ajouter de nouveaux messages.

## 4. Reconstruire Silver et contrôler la qualité

```powershell
# Aperçu intermédiaire facultatif
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/preview_opensky_silver.py

docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_stream_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_history_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_silver.py
```

| Sortie | Chemin local |
| --- | --- |
| Historique typé | `data/delta/silver/opensky_history` |
| Flux typé | `data/delta/silver/opensky_stream` |
| Table commune dédupliquée | `data/delta/silver/opensky_observations` |
| Rejets | `data/delta/quarantine/opensky_history` et `data/delta/quarantine/opensky_stream` |

La table commune conserve `icao24` en texte et expose `position_at` en UTC. L’historique ne fournit pas `callsign`, `altitude_m` ni `vitesse_m_s`. Ces champs valent `NULL` pour cette source. La clé attendue est `icao24` + `position_time`. Le script retire les doublons exacts et arrête le traitement si des lignes différentes partagent encore une clé.

### Great Expectations et quarantaine

Great Expectations **1.1.0** a fonctionné avec Python 3.8 dans l’image Spark utilisée. Pour lancer le contrôle de Silver et le test de latitude invalide en mémoire :

```powershell
docker compose run --rm --entrypoint sh spark -c 'python3 -m pip install --no-cache-dir --target /tmp/gx great-expectations==1.1.0 && PYTHONPATH=/tmp/gx /opt/spark/bin/spark-submit --master local[2] --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog /app/lakehouse/validate_opensky_silver.py'

docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/test_opensky_quarantine.py
```

Résultats attendus avec les entrées validées : **9 règles OK**, latitude 95 détectée, puis **0 ligne acceptée et 1 rejet** relu dans `data/delta/test/quarantine_check/rejets`. Le test écrit sous `data/delta/test/`.

## 5. Refaire la démonstration des alertes dynamiques

### Initialiser PostgreSQL et connecter Debezium

```powershell
docker compose up -d kafka postgres connect
Invoke-RestMethod http://localhost:8083/
docker compose exec postgres psql -U aerowatch -d aerowatch
```

Dans `psql`, le seuil initial de référence est 250 m/s. `ON CONFLICT` conserve une règle déjà présente.

```sql
CREATE TABLE IF NOT EXISTS public.alert_rules (
    rule_id TEXT PRIMARY KEY,
    threshold_mps NUMERIC(8, 2) NOT NULL
);

INSERT INTO public.alert_rules (rule_id, threshold_mps)
VALUES ('high_speed', 250)
ON CONFLICT (rule_id) DO NOTHING;

SELECT * FROM public.alert_rules;
SHOW wal_level;
```

Vérifier `wal_level = logical` et quitter avec `\q`. Si le connecteur doit être créé ou reconfiguré, saisir le mot de passe local du service PostgreSQL à l’invite. Le bloc utilise le même nom de connecteur et les mêmes noms de slot et de publication que la démo.

```powershell
$dbPassword = (Get-Credential -UserName aerowatch -Message 'Mot de passe PostgreSQL local').GetNetworkCredential().Password
$config = @{
    'connector.class' = 'io.debezium.connector.postgresql.PostgresConnector'
    'database.hostname' = 'postgres'
    'database.port' = '5432'
    'database.user' = 'aerowatch'
    'database.password' = $dbPassword
    'database.dbname' = 'aerowatch'
    'topic.prefix' = 'aerowatch'
    'table.include.list' = 'public.alert_rules'
    'plugin.name' = 'pgoutput'
    'slot.name' = 'aerowatch_alert_rules'
    'publication.name' = 'aerowatch_alert_rules'
    'publication.autocreate.mode' = 'filtered'
    'decimal.handling.mode' = 'double'
} | ConvertTo-Json

Invoke-RestMethod -Method Put -Uri 'http://localhost:8083/connectors/alert-rules/config' -ContentType 'application/json' -Body $config | Select-Object name
Remove-Variable dbPassword, config
Invoke-RestMethod 'http://localhost:8083/connectors/alert-rules/status' | ConvertTo-Json -Depth 10
```

Attendre que le connecteur et sa tâche soient `RUNNING`. Puis placer le seuil à 220 pour la première partie de la démo.

```powershell
docker compose exec postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 220 WHERE rule_id = 'high_speed';"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic aerowatch.public.alert_rules --from-beginning --max-messages 2 --timeout-ms 15000
```

Sur un topic neuf, les deux messages attendus sont `payload.op = r` pour le chargement initial et `payload.op = u` pour la mise à jour, dont la valeur se trouve dans `payload.after.threshold_mps`. Sur un topic déjà utilisé, `--from-beginning` relit d’abord les anciens événements.

### Compiler et démarrer Flink

```powershell
docker compose up -d flink-jobmanager flink-taskmanager
Invoke-RestMethod http://localhost:8081/overview | ConvertTo-Json
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.alert-test --partitions 1 --replication-factor 1
docker run --rm --mount "type=bind,source=$($PWD.Path),target=/workspace" -w /workspace/flink maven:3.9-eclipse-temurin-17 mvn -B clean package
```

Vérifier **1 TaskManager**, **2 slots** et **BUILD SUCCESS**. Le POM final aligne `jackson-core` et `jackson-databind` sur **2.18.6** et reloge Jackson sous `aerowatch.shaded.jackson`. Cette correction résout le conflit observé sur `JsonParser.getNumberTypeFP()`.

Si un job équivalent est déjà en cours d’exécution, reprendre avec son JobID. Sinon, soumettre le JAR :

```powershell
docker compose cp ./flink/target/speed-alerts-1.0.jar flink-jobmanager:/tmp/speed-alerts.jar
docker compose exec flink-jobmanager flink run -d -m flink-jobmanager:8081 -c SpeedAlerts /tmp/speed-alerts.jar
docker compose logs --since 2m -f flink-taskmanager
```

Relever le JobID dans le [tableau de bord Flink](http://localhost:8081), et attendre le dernier message `REGLE ACTIVE : 220.0 m/s`. La lecture initiale du topic des règles peut afficher les anciens seuils avant le seuil courant.

### Tester la même observation aux deux seuils

Dans un deuxième terminal PowerShell :

```powershell
$test = '{"state":["a0e001","TEST01","Morocco",null,null,null,null,null,false,230.0]}'
$test | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
```

Attendre `ALERTE | avion=a0e001 | vitesse=230.0 | seuil=220.0`, puis :

```powershell
docker compose exec postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 250 WHERE rule_id = 'high_speed';"
```

Attendre la **nouvelle** ligne `REGLE ACTIVE : 250.0 m/s` avant de renvoyer :

```powershell
$test | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
```

Vérifier `OK | avion=a0e001 | vitesse=230.0 | seuil=250.0` avec le **même JobID**. Ce test écrit les décisions dans les logs Flink. Le topic synthétique est distinct de celui que Spark ingère dans Bronze.

### Diagnostiquer un job arrêté

Si le suivi des logs reste ouvert sur `CANCELED`, utiliser **Ctrl+C** pour quitter le suivi. Depuis PowerShell :

```powershell
(Invoke-RestMethod 'http://localhost:8081/jobs/overview').jobs |
    Select-Object jid, name, state
$jobId = Read-Host 'JobID à examiner'
Invoke-RestMethod "http://localhost:8081/jobs/$jobId/exceptions" | ConvertTo-Json -Depth 10
```

## 6. Reprendre au Sprint 4

- [ ] Lire `data/delta/silver/opensky_observations` et construire le premier KPI Gold avec Spark SQL.
- [ ] Regrouper les positions par heure UTC de `position_at`, puis calculer le nombre d’observations et le nombre d’appareils distincts (`icao24`).
- [ ] Écrire la table Gold et vérifier qu’une reconstruction depuis les mêmes entrées donne les mêmes résultats.
- [ ] Brancher un premier KPI au tableau de bord et comparer sa valeur à une requête Spark SQL sur le même périmètre.

**Tâches du flux restant à confirmer** · collecte périodique, gestion des erreurs et configuration d’accès hors Git, échantillon autorisé pour le rejeu. Le collecteur validé ici effectue un seul appel par lancement. La relance Spark sur checkpoint et la reconstruction Silver ont déjà été testées.

**Pour une passation** · indiquer la branche ou le commit contenant les fichiers, le dernier test exécuté et la prochaine tâche prise en charge.
