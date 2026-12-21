# Guide de reprise AeroWatch

> Checkpoint Sprint 3.6 : [guide de reprise de l’équipe](docs/REPRISE_EQUIPE.md), démonstration Snapshot et infrastructure séparée.

**Équipe** · Farah HANTI, Mohammed Soulimani et Ahmed MASBAH  
**Point de reprise** · 6 décembre 2026  
**Périmètre** · Lakehouse OpenSky, qualité des données, alertes et orchestration Airflow.

## Situation au moment de la passation

Le DAG `aerowatch_lakehouse` a réussi ses **9 tâches** lors du run manuel du **6 décembre 2026 à 15:19:33 UTC**, en environ 11 min 15 s. La construction et la validation de Silver, les agrégats Gold et les zones, les segments de trajectoire, l’entraînement K-means et l’export du dashboard ont tous terminé en `success`.

L’image Airflow a été reconstruite avec Spark et les dépendances Python des jobs. La tâche `validate_opensky_silver`, qui échouait auparavant, est passée au vert. L’interface Airflow a répondu sur le port local `8082`.

## À reprendre par le collègue

1. **Valider le rejeu du DAG.** Utiliser les mêmes entrées Bronze pour deux exécutions consécutives, en évitant l’arrivée de nouvelles données pendant le test. Avant chaque run, noter la version Delta des deux tables Bronze si elle est disponible. Relever dans `build_opensky_silver` et `validate_opensky_silver` le nombre d’observations Silver, le nombre de doublons sur `(icao24, position_time)` et le bilan des contrôles qualité. Les deux runs doivent réussir avec le même total Silver, zéro doublon et le même bilan qualité. Comparer aussi la valeur d’un KPI Gold sur le même périmètre. Si les entrées du run du 6 décembre ne sont plus disponibles à l’identique, utiliser un nouveau run de référence sur un état Bronze stable. Conserver les deux identifiants de run et les compteurs dans le rapport.
2. **Vérifier le dashboard.** Repérer les fichiers écrits dans les logs de `export_dashboard`. Ouvrir ou actualiser le dashboard avec ces fichiers, puis comparer au moins un KPI affiché avec l’agrégat Gold correspondant sur le même périmètre. Confirmer également l’actualisation dans Power BI si c’est le support retenu pour la soutenance.
3. **Importer le dashboard Grafana et vérifier le monitoring.** Suivre la procédure ci-dessous pour récupérer les panneaux du dashboard AeroWatch, puis vérifier les métriques. Compléter au besoin le catalogue Bronze, Silver et Gold avec le chemin, la source, le schéma et le rôle de chaque table.
4. **Finaliser la soutenance.** Mettre à jour le rapport, les slides et les fiches de contribution. Joindre la capture Airflow des neuf tâches au vert, le résultat du rejeu et une capture du dashboard après actualisation.

### Démarrer Airflow sur une autre machine

Récupérer la branche ou le commit de passation contenant le service `airflow`, son Dockerfile, le DAG et les scripts Lakehouse. Depuis la racine du dépôt, dans PowerShell :

```powershell
docker compose up -d --build airflow
docker compose ps airflow
curl.exe -i --max-time 5 http://127.0.0.1:8082/health
```

Ouvrir [Airflow sur le port 8082](http://127.0.0.1:8082), puis utiliser **Trigger DAG** sur `aerowatch_lakehouse`. Les tables Bronze doivent déjà être présentes pour le run. Les sections ci-dessous décrivent comment reconstruire ces entrées si nécessaire. Si l’interface ne répond pas, consulter `docker compose logs --tail=100 airflow`.

Vérifier lors de la passation que le commit transmis est accessible et indiquer son identifiant avec les prochains résultats de test.

### Importer le dashboard Grafana

1. Récupérer le commit qui contient `monitoring/aerowatch-grafana.json`. Démarrer Grafana et Prometheus depuis le projet Compose.
2. Dans Grafana, ouvrir **Dashboards → New → Import dashboard**. Choisir le fichier `monitoring/aerowatch-grafana.json`, sélectionner la source **Prometheus** si Grafana la demande, puis cliquer sur **Import**.
3. Ouvrir le dashboard importé et vérifier les quatre panneaux **Débit Kafka**, **Temps depuis la dernière publication**, **Erreurs de collecte** et **Rejets Silver**.

Le JSON contient les panneaux et leurs requêtes. Si un panneau affiche **No data**, vérifier d’abord la source Prometheus, l’état des cibles et la période sélectionnée dans Grafana. Les valeurs dépendent de l’activité du collecteur et des métriques disponibles sur cette installation.

## Résultats de référence du 29 novembre

Ces mesures proviennent des essais initiaux. Sur une autre machine, les volumes du flux dépendent des messages disponibles dans Kafka et du checkpoint local.


| **Étape**             | **Réalisation**                                                                     | **Résultat observé**                                                                                                                    |
| --------------------- | ----------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| Historique | CSV OpenSky → Spark → Delta Bronze                                                  | 267 520 observations, 2 fichiers Parquet. Table relue avec Spark.                                                                       |
| Flux       | API OpenSky → producteur Python → Kafka → Spark Structured Streaming → Delta Bronze | 1 message manuel et 24 du collecteur. Total de 25 après une relance de Spark avec le même checkpoint.                                   |
| Silver     | Typage, contrôles de coordonnées, union et déduplication                            | 267 545 lignes avant déduplication. 240 doublons exacts historiques retirés. 267 305 lignes finales, dont 25 du flux, et 0 clé répétée. |
| Qualité    | Great Expectations et test de quarantaine Delta                                     | 9 contrôles passés. Latitude 95 détectée. Test isolé : 0 ligne acceptée, 1 rejet relu avec son motif.                                   |
| Alertes    | PostgreSQL → Debezium → Kafka → Flink                                               | Une observation à 230 m/s donne ALERTE au seuil de 220 m/s, puis OK au seuil de 250 m/s après modification à chaud.                     |

## 1. Préparer l’environnement

Exécuter les commandes dans **PowerShell**, à la racine du dépôt [AeroWatch](https://github.com/farahhanti01/AeroWatch), avec Docker Desktop démarré. Si le dossier n’existe pas encore localement :

```
git clone https://github.com/farahhanti01/AeroWatch.git
Set-Location AeroWatch
```

```
git status --short --branch
docker compose version
docker info --format '{{.ServerVersion}}'
docker compose config --services
```

Récupérer la branche de l’équipe qui contient les scripts de ce guide si elle diffère de la branche initiale. Le Compose utilisé pour la démo déclare `kafka`, `collector`, `spark`, `postgres`, `connect`, `flink-jobmanager` `flink-taskmanager` et `airflow`. La présence des fichiers et services sur le dépôt distant dépend des commits poussés par l’équipe.

Placer le CSV [OpenSky Aviation Dataset sur Zenodo](https://zenodo.org/records/12751775) dans `data/samples/opensky_aviation_dataset.csv`. Son en-tête est `time,icao24,lat,lon,batch_num,seq_num`. Conserver localement les données générées sous `data/delta/`, le checkpoint sous `checkpoints/` et les JAR générés sous `flink/target/`. Vérifier leur exclusion avant le commit avec `git status --short`.

### Paramètres Spark à réutiliser

Ce bloc est à définir une fois par terminal. Compose utilise `spark-submit` comme point d’entrée. Le dernier argument des commandes suivantes indique le script à exécuter.

```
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

```
Get-Content .\data\samples\opensky_aviation_dataset.csv -TotalCount 5
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/ingestion/batch/load_opensky_history.py
```

Sortie `data/delta/bronze/opensky_history/`. Vérifier le nombre d’observations relues, les colonnes `source_file` et `ingested_at`, et la présence de `_delta_log/`. Spark affiche cinq lignes d’aperçu. L’écriture en mode `overwrite` reconstruit cette table à partir du CSV.

## 3. Refaire le flux OpenSky vers Bronze

### Tester l’API et préparer Kafka

```
$url = 'https://opensky-network.org/api/states/all?lamin=29&lomin=-13&lamax=36&lomax=-1'
$reponse = Invoke-RestMethod -Uri $url -TimeoutSec 30 -ErrorAction Stop
$reponse.states.Count
if ($reponse.states.Count -gt 0) { ConvertTo-Json -InputObject $reponse.states[0] }

docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.raw --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Le test manuel est facultatif. Si le bloc précédent a renvoyé au moins une observation, publier une ligne JSON dans le même terminal. Ce message s’ajoute à ceux du collecteur.

```
$message = @{ time = $reponse.time; state = $reponse.states[0] } | ConvertTo-Json -Compress
$message | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw
```

### Démarrer la collecte et le traitement automatiques

Si un job Spark lit déjà Kafka dans un terminal, l’arrêter avant de lancer le service `spark-stream`. Les deux lecteurs utiliseraient le même checkpoint.

```powershell
$env:AEROWATCH_DAG_SCHEDULE = '*/30 * * * *'
docker compose up -d --build kafka collector spark-stream airflow
docker compose logs --tail=30 collector spark-stream
```

Attendre une publication confirmée dans les logs du collecteur. Spark traite les nouveaux messages vers `data/delta/bronze/opensky_stream/` avec le checkpoint `checkpoints/opensky_stream/`. Conserver la table et le checkpoint ensemble lors des redémarrages. Le collecteur se relance toutes les 300 secondes par défaut. Le réglage `OPENSKY_INTERVAL_SECONDS` permet de modifier cet intervalle.

Pour automatiser Silver, Gold et l’export, charger l’historique Bronze une première fois comme décrit en section 2, puis activer le DAG `aerowatch_lakehouse` dans Airflow. Le réglage ci-dessus lance un run toutes les 30 minutes. Sans `AEROWATCH_DAG_SCHEDULE`, le DAG reste manuel. Le paramètre `jour_export` permet de choisir une autre date UTC lors d’un déclenchement manuel.

### Ouvrir la carte AeroWatch

Pour tester les **positions récentes**, démarrer Kafka et le collecteur depuis la racine du dépôt.

```powershell
docker compose up -d kafka collector
docker compose logs --tail=20 collector
```

Attendre un message `Messages confirmés par Kafka` avec un total supérieur à zéro. Dans un second terminal PowerShell, à la racine du dépôt, lancer le serveur web et laisser le terminal ouvert.

```powershell
py -m http.server 8765 --bind 127.0.0.1
```

Ouvrir [la carte AeroWatch](http://127.0.0.1:8765/web/).

- **Positions récentes cochée** · La carte lit `data/delta/live/positions.json` toutes les 15 secondes. Le collecteur renouvelle ce fichier après chaque publication réussie dans Kafka. Observer l’heure **Dernière collecte** et les marqueurs sans recharger la page. Cette vue fonctionne dès que le collecteur publie.
- **Positions récentes décochée** · La carte affiche les observations de l’instantané Airflow. Cocher **Trajectoires** pour afficher les segments enregistrés. Les indicateurs en haut de la page correspondent à la date UTC de cet instantané. Pour les actualiser, ouvrir de nouveau la page après un nouvel export Airflow.

Pour une **courte démonstration**, passer de 300 à 30 secondes entre les collectes.

```powershell
$env:OPENSKY_INTERVAL_SECONDS = '30'
docker compose up -d collector
docker compose logs --tail=15 -f collector
```

Vérifier que les logs affichent `Prochaine collecte dans 30 secondes`. Après la démonstration, rétablir l’intervalle habituel.

```powershell
$env:OPENSKY_INTERVAL_SECONDS = '300'
docker compose up -d collector
```

## 4. Reconstruire Silver et contrôler la qualité

```
# Aperçu intermédiaire facultatif
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/preview_opensky_silver.py

docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_stream_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_history_silver.py
docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/build_opensky_silver.py
```

| **Sortie**                | **Chemin local**                                                                  |
| ------------------------- | --------------------------------------------------------------------------------- |
| Historique typé           | `data/delta/silver/opensky_history`                                               |
| Flux typé                 | `data/delta/silver/opensky_stream`                                                |
| Table commune dédupliquée | `data/delta/silver/opensky_observations`                                          |
| Rejets                    | `data/delta/quarantine/opensky_history` et `data/delta/quarantine/opensky_stream` |

La table commune conserve `icao24` en texte et expose `position_at` en UTC. L’historique ne fournit pas `callsign`, `altitude_m` ni `vitesse_m_s`. Ces champs valent `NULL` pour cette source. La clé attendue est `icao24` + `position_time`. Le script retire les doublons exacts et arrête le traitement si des lignes différentes partagent encore une clé.

### Great Expectations et quarantaine

Great Expectations **1.1.0** a fonctionné avec Python 3.8 dans l’image Spark utilisée. Pour lancer le contrôle de Silver et le test de latitude invalide en mémoire :

```
docker compose run --rm --entrypoint sh spark -c 'python3 -m pip install --no-cache-dir --target /tmp/gx great-expectations==1.1.0 && PYTHONPATH=/tmp/gx /opt/spark/bin/spark-submit --master local[2] --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog /app/lakehouse/validate_opensky_silver.py'

docker compose run --rm spark @sparkCommon --packages $deltaPackage /app/lakehouse/test_opensky_quarantine.py
```

Résultats attendus avec les entrées validées : **9 règles OK**, latitude 95 détectée, puis **0 ligne acceptée et 1 rejet** relu dans `data/delta/test/quarantine_check/rejets`. Le test écrit sous `data/delta/test/`.

## 5. Refaire la démonstration des alertes dynamiques

### Initialiser PostgreSQL et connecter Debezium

```
docker compose up -d kafka postgres connect
Invoke-RestMethod http://localhost:8083/
docker compose exec postgres psql -U aerowatch -d aerowatch
```

Dans `psql`, le seuil initial de référence est 250 m/s. `ON CONFLICT` conserve une règle déjà présente.

```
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

```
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

```
docker compose exec postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 220 WHERE rule_id = 'high_speed';"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic aerowatch.public.alert_rules --from-beginning --max-messages 2 --timeout-ms 15000
```

Sur un topic neuf, les deux messages attendus sont `payload.op = r` pour le chargement initial et `payload.op = u` pour la mise à jour, dont la valeur se trouve dans `payload.after.threshold_mps`. Sur un topic déjà utilisé, `--from-beginning` relit d’abord les anciens événements.

### Compiler et démarrer Flink

```
docker compose up -d flink-jobmanager flink-taskmanager
Invoke-RestMethod http://localhost:8081/overview | ConvertTo-Json
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.alert-test --partitions 1 --replication-factor 1
docker run --rm --mount "type=bind,source=$($PWD.Path),target=/workspace" -w /workspace/flink maven:3.9-eclipse-temurin-17 mvn -B clean package
```

Vérifier **1 TaskManager**, **2 slots** et **BUILD SUCCESS**. Le POM final aligne `jackson-core` et `jackson-databind` sur **2.18.6** et reloge Jackson sous `aerowatch.shaded.jackson`. Cette correction résout le conflit observé sur `JsonParser.getNumberTypeFP()`.

Si un job équivalent est déjà en cours d’exécution, reprendre avec son JobID. Sinon, soumettre le JAR :

```
docker compose cp ./flink/target/speed-alerts-1.0.jar flink-jobmanager:/tmp/speed-alerts.jar
docker compose exec flink-jobmanager flink run -d -m flink-jobmanager:8081 -c SpeedAlerts /tmp/speed-alerts.jar
docker compose logs --since 2m -f flink-taskmanager
```

Relever le JobID dans le [tableau de bord Flink](http://localhost:8081/), et attendre le dernier message `REGLE ACTIVE : 220.0 m/s`. La lecture initiale du topic des règles peut afficher les anciens seuils avant le seuil courant.

### Tester la même observation aux deux seuils

Dans un deuxième terminal PowerShell :

```
$test = '{"state":["a0e001","TEST01","Morocco",null,null,null,null,null,false,230.0]}'
$test | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
```

Attendre `ALERTE | avion=a0e001 | vitesse=230.0 | seuil=220.0`, puis :

```
docker compose exec postgres psql -U aerowatch -d aerowatch -c "UPDATE public.alert_rules SET threshold_mps = 250 WHERE rule_id = 'high_speed';"
```

Attendre la **nouvelle** ligne `REGLE ACTIVE : 250.0 m/s` avant de renvoyer :

```
$test | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
```

Vérifier `OK | avion=a0e001 | vitesse=230.0 | seuil=250.0` avec le **même JobID**. Ce test écrit les décisions dans les logs Flink. Le topic synthétique est distinct de celui que Spark ingère dans Bronze.

### Diagnostiquer un job arrêté

Si le suivi des logs reste ouvert sur `CANCELED`, utiliser **Ctrl+C** pour quitter le suivi. Depuis PowerShell :

```
(Invoke-RestMethod 'http://localhost:8081/jobs/overview').jobs |
    Select-Object jid, name, state
$jobId = Read-Host 'JobID à examiner'
Invoke-RestMethod "http://localhost:8081/jobs/$jobId/exceptions" | ConvertTo-Json -Depth 10
```

## Vérifications complémentaires sur la collecte

Le collecteur des essais du 29 novembre effectuait un appel par lancement. Si la collecte périodique fait partie de la démonstration finale, vérifier sa configuration actuelle, la gestion des erreurs et la conservation des paramètres d’accès hors Git. Pour le rejeu, utiliser un échantillon d’entrée stable.

## Sécurité après Sprint 2.5 (installation locale existante)

Le compte du connecteur alert-rules utilise désormais aerowatch_cdc, dédié à SELECT et REPLICATION. La publication et le slot aerowatch_alert_rules existants sont conservés. Les sections de configuration initiale ci-dessus décrivent la recette historique; pour le connecteur déjà migré, ne pas les rejouer. Les mots de passe actifs sont dans .env, ignoré par Git. La variable AEROWATCH_POSTGRES_PASSWORD est utilisée par Compose lors de l'initialisation PostgreSQL; AEROWATCH_CDC_PASSWORD correspond au connecteur. Aucune recréation du volume ni du connecteur n'est requise pour la reprise.

```powershell
# Afficher uniquement des paramètres non sensibles du connecteur
$c = Invoke-RestMethod http://localhost:8083/connectors/alert-rules/config
$c.'database.user'
$c.'slot.name'
$c.'publication.name'
Invoke-RestMethod http://localhost:8083/connectors/alert-rules/status
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT rolname,rolsuper,rolreplication FROM pg_roles WHERE rolname IN ('aerowatch','aerowatch_cdc');"
```

Pour les détails de validation et du retour arrière, voir audit/sprint2_5/06_GUIDE_VISUALISATION.md et les scripts security_change.ps1/security_rollback.ps1. Ne pas réutiliser les anciens identifiants historiques.
