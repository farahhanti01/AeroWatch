# AeroWatch · 00 · État initial

Inspection du 8 décembre 2026 · C:\Dev\Projects\AeroWatch · Révision `3df57ab`

Le [cahier des charges local](Cahier_des_charges_AeroWatch.md) sert de référence. Le [README](../README.md), le [guide de reprise](../Guide_reprise_AeroWatch.md), le [plan par sprints](../SPRINTS.md) et le cahier des charges ont été lus intégralement. Les constats sur l’implémentation reposent sur le code, les configurations et l’historique Git. Les résultats d’exécution cités proviennent du guide. Les vérifications locales ont porté sur les outils et la résolution statique de Compose. Aucun pipeline, appel aux sources externes, build ou service n’a été lancé.

## Dépôt Git

- Branche active `mohammed`, sans branche amont affichée. `HEAD`, `main` et la référence locale `origin/main` pointent sur `3df57ab`, merge de la PR #1 depuis `farahhanti01/farah`, daté du 7 décembre 2026. Écart local avec `origin/main` de 0 commit de chaque côté. État distant non interrogé.
- Remote `origin` configuré vers `https://github.com/farahhanti01/AeroWatch.git`. Avant rédaction, 39 fichiers suivis, aucune modification indexée ou non indexée des fichiers suivis et un fichier non suivi, `audit/Cahier_des_charges_AeroWatch.md`. Le présent rapport s’ajoute à ces fichiers non suivis.
- 25 commits accessibles depuis les références locales, du 23 novembre au 7 décembre, sous les noms d’auteur Git `farahhanti01` (16) et `Farah` (9). Aucun autre auteur n’apparaît dans cet historique. Le merge fixe le point de reprise local.

## Arborescence

Inventaire du projet, avec le dossier interne Git représenté par son entrée et les fichiers d’audit locaux inclus.

```text
.
├── .git/
├── .gitignore
├── README.md
├── Guide_reprise_AeroWatch.md
├── SPRINTS.md
├── compose.yaml
├── airflow/
│   ├── Dockerfile
│   └── dags/aerowatch_pipeline.py
├── audit/
│   ├── Cahier_des_charges_AeroWatch.md
│   └── 00_ETAT_INITIAL.md
├── data/
│   └── samples/
│       ├── .gitkeep
│       └── opensky_aviation_dataset.csv
├── docs/
│   └── .gitkeep
├── flink/
│   ├── pom.xml
│   ├── src/main/java/SpeedAlerts.java
│   └── target/
│       ├── original-speed-alerts-1.0.jar
│       ├── speed-alerts-1.0.jar
│       ├── classes/
│       │   ├── SpeedAlerts.class
│       │   └── SpeedAlerts$ApplyThreshold.class
│       ├── maven-archiver/pom.properties
│       └── maven-status/maven-compiler-plugin/compile/default-compile/
│           ├── createdFiles.lst
│           └── inputFiles.lst
├── ingestion/
│   ├── batch/load_opensky_history.py
│   └── streaming/
│       ├── collect_opensky.py
│       └── load_opensky_stream.py
├── lakehouse/
│   ├── .gitkeep
│   ├── build_opensky_gold.py
│   ├── build_opensky_gold_zones.py
│   ├── build_opensky_history_silver.py
│   ├── build_opensky_silver.py
│   ├── build_opensky_stream_silver.py
│   ├── build_opensky_trajectory_segments.py
│   ├── export_dashboard.py
│   ├── export_opensky_gold.py
│   ├── preview_opensky_silver.py
│   ├── test_opensky_quarantine.py
│   ├── train_opensky_kmeans.py
│   └── validate_opensky_silver.py
├── monitoring/
│   ├── aerowatch-grafana.json
│   └── prometheus.yml
└── web/
    ├── dashboard.js
    └── index.html
```

## Technologies, modules et dépendances

| Module | Rôle et dépendances observés |
| --- | --- |
| `ingestion/batch` | PySpark 3.5.3 et Delta Lake 3.2.0 (Scala 2.12). Le CSV historique alimente `data/delta/bronze/opensky_history` avec métadonnées de provenance. Le CSV suivi fait 16 655 433 octets et contient `time,icao24,lat,lon,batch_num,seq_num`. |
| `ingestion/streaming` | Collecteur Python 3.11, HTTP via `urllib`, `confluent-kafka` 2.8.0 et `prometheus-client` 0.21.1. OpenSky, zone Maroc par défaut, publie dans `opensky.states.raw`. Cadence configurable, 300 s par défaut. Le collecteur produit aussi `data/delta/live/positions.json`. Spark Structured Streaming utilise le connecteur Kafka 3.5.3 et écrit `bronze/opensky_stream` avec checkpoint `checkpoints/opensky_stream`. |
| `lakehouse` · Silver | PySpark et Delta. Typage et filtrage des deux tables Bronze, quarantaine par source, consolidation UTC sur `(icao24, position_time)` avec priorité au flux. L’offset départage les doublons du flux sous l’hypothèse d’une partition Kafka. Great Expectations 1.1.0 contrôle la table consolidée. Scripts d’aperçu, de test de quarantaine et mode `--test-reconciliation` présents. |
| `lakehouse` · Gold et ML | Spark SQL calcule les KPI horaires et par zone. Les scripts créent des segments puis entraînent K-means avec Spark MLlib sur des variables de vitesse, d’altitude et de cap. Coupure temporelle, silhouette lorsque calculable et scores par distance au centre. `mlflow-skinny` 2.17.2 trace les essais dans `data/mlflow`. Exports JSON pour la restitution. |
| `flink` | Job Java ciblant 17, Maven Shade 3.6.0, Flink 1.20.5 déclaré dans le POM, connecteur Kafka 3.4.0-1.20 et Jackson 2.18.6 relogé. Le job reçoit les observations et les changements CDC issus de `public.alert_rules` via `aerowatch.public.alert_rules`. La règle `high_speed` est stockée en état diffusé et les décisions sont envoyées à `.print()`. |
| `airflow` | Airflow 2.10.5 sous Python 3.11, Spark 3.5.3, Java 17 et dépendances Python du lakehouse, dont NumPy 1.24.4. Le DAG `aerowatch_lakehouse` chaîne neuf tâches BashOperator, de Silver à l’export. Il dépend des deux tables Bronze déjà chargées. Déclenchement manuel par défaut, calendrier facultatif et un run actif à la fois. |
| `monitoring` | Prometheus scrute le collecteur à `collector:8000` et lui-même toutes les 15 s. Le JSON Grafana prévoit quatre panneaux, débit des messages confirmés, délai depuis la dernière publication, erreurs de collecte et rejets Silver du flux. |
| `web` | HTML et JavaScript, Leaflet 1.9.4 par CDN et tuiles OpenStreetMap. Lecture de `dashboard.json` pour l’instantané avec KPI et trajectoires, et de `positions.json` pour les positions récentes, interrogées toutes les 15 s. Le chemin direct du collecteur à la carte est indépendant du traitement Gold. |

## Services Docker

`docker compose config --quiet` a retourné le code 0 et `docker compose config --services` a listé les 11 services. Les deux commandes ont signalé un accès refusé au fichier de configuration utilisateur Docker. Les ports ci-dessous sont ceux déclarés pour l’hôte.

| Service | Image ou build | Configuration principale |
| --- | --- | --- |
| `spark` | `apache/spark:3.5.3-python3` | Dépôt monté sur `/app`, `spark-submit` en `local[2]` avec Delta, chargement historique par défaut. |
| `spark-stream` | Hérite de `spark` | Dépend de Kafka, ajoute le connecteur Spark Kafka et lance le lecteur Bronze. Redémarrage `unless-stopped`. |
| `kafka` | `apache/kafka:3.9.1` | Nœud unique KRaft broker et contrôleur, PLAINTEXT interne 9092, contrôleur 9093, réplication des offsets à 1. |
| `collector` | `python:3.11-slim` | Dépend de Kafka. Monte le dépôt en lecture seule et le répertoire live en écriture. Installe deux paquets au démarrage. URL et intervalle configurables. |
| `postgres` | `postgres:16` | Base locale AeroWatch, mot de passe de développement déclaré dans Compose et `wal_level=logical`. |
| `connect` | `quay.io/debezium/connect:3.3` | Dépend de Kafka et PostgreSQL, topics internes à réplication 1, `127.0.0.1:8083`. Enregistrement du connecteur documenté comme manuel. |
| `flink-jobmanager` | `flink:1.20-java17` | RPC interne au nom du service, interface `127.0.0.1:8081`. Soumission du JAR documentée comme manuelle. |
| `flink-taskmanager` | `flink:1.20-java17` | Dépend du JobManager, deux slots. |
| `airflow` | Build `./airflow` | Mode standalone, SequentialExecutor, DAG monté depuis le dépôt, volume `airflow_state`, `127.0.0.1:8082` vers 8080. |
| `prometheus` | `prom/prometheus` | YAML monté en lecture seule, volume `prometheus_data`, `127.0.0.1:9090`. |
| `grafana` | `grafana/grafana` | Volume `grafana_data`, `127.0.0.1:3000`. Import du tableau documenté comme manuel. |

Les seuls volumes nommés explicitement sont ceux d’Airflow, Prometheus et Grafana. La persistance effective de Kafka et PostgreSQL, la disponibilité des images et l’ordre de démarrage restent à vérifier. Compose ne définit pas de contrôles de santé.

## Contributions de Farah et état déclaré des sprints

| Commits | Changements visibles |
| --- | --- |
| `84e3ea4`, `63516a4`, `f3844b8` | Arborescence, plan par sprints, premier chargement historique et CSV. |
| `702cb03` | Chargement du flux, validations et quarantaine Silver, configuration CDC et job Flink. |
| `6d947df`, `4b15f3a` | KPI Gold, exports, carte web et premières consignes de reprise. |
| `50b5ade`, `d5e101f`, `4348a4c` | Automatisation du flux vers Bronze, qualité et réconciliation Silver. Le diff de `4348a4c` porte sur Silver. La validation du rejeu de bout en bout reste à reproduire. |
| `5dbd693`, `e173538` | DAG et image Airflow, segments, K-means, export, Prometheus et tableau Grafana. |
| `577f51f`, `50d8228`, `e0c1ac0` | Guide de reprise, carte des positions récentes, cadence du DAG et derniers ajustements documentaires. |

Les six sprints figurent dans le plan du dépôt et toutes ses cases sont décochées. Le tableau ci-dessous rapproche ces sprints des réalisations déclarées dans le guide et du code livré. Le planning sur six semaines du cahier des charges suit un découpage différent.

| Sprint du dépôt | Déclarations et état à la reprise |
| --- | --- |
| 1 · Batch | Le guide rapporte 267 520 observations historiques et deux fichiers Parquet, relus avec Spark. Le CSV et le script de chargement sont présents. |
| 2 · Quasi temps réel | Le guide rapporte 25 messages, dont un manuel, conservés après relance avec le même checkpoint. Le collecteur périodique et `spark-stream` sont présents. Le rejeu à partir de réponses enregistrées reste à démontrer. |
| 3 · Qualité et alertes | Le guide rapporte 267 305 observations Silver et zéro clé répétée, neuf contrôles qualité et un rejet isolé. Une vitesse de 230 m/s déclenche une alerte à 220 puis donne OK à 250 après modification à chaud. Le code et les scripts correspondants sont présents. La démonstration porte sur des décisions dans les logs. |
| 4 · Réconciliation et KPI | La consolidation, les agrégats Gold et la carte web sont présents. Le guide demande deux runs avec entrées Bronze stables et une comparaison du KPI affiché avec Gold. |
| 5 · ML et exploitation | Le guide déclare neuf tâches Airflow réussies le 6 décembre à 15:19:33 UTC, en environ 11 min 15 s. K-means, tracking MLflow local et tableau Grafana existent dans les sources. L’affichage des métriques Grafana et la reproductibilité du résultat ML restent à vérifier. |
| 6 · Recette et soutenance | Le guide laisse ouverts le rejeu du DAG, la comparaison du dashboard, la vérification Grafana et la finalisation des livrables. |

## Exigences principales et sujets pour l’audit approfondi

| Domaine | Exigence de référence | État préliminaire et contrôle à mener |
| --- | --- | --- |
| Collecte | OpenSky historique et récent, METAR, OurAirports, règles et zones PostgreSQL, gestion des quotas et des retries. | Implémentations OpenSky et règle de vitesse repérées. Aucun collecteur METAR, import OurAirports ou traitement des zones via CDC repéré. La boucle expire et recommence à intervalle fixe, sans mécanisme explicite de backoff par quota. Vérifier couverture, authentification, quotas et scénario de rejeu. |
| Streaming | Kafka, CDC Debezium, Flink avec event time, watermarks, déduplication, fenêtres 5/15/60 min, événements enrichis, alertes et DLQ. | Flink utilise `noWatermarks()` et écrit les décisions dans les logs. Aucun sink Kafka Flink ni implémentation de ces fenêtres, d’une DLQ ou de la déduplication dans ce job repéré. Le flux Bronze local lit directement le topic brut via Spark. Documenter la correspondance entre les topics réels et les topics de référence. |
| Fabric | Valider le chemin Flink vers Eventstreams et Delta si l’accès Fabric est possible, avec un scénario local de secours. | Aucun connecteur Fabric/Eventstreams ou pipeline Data Factory repéré. Vérifier l’accès au Trial et le parcours de secours retenu, sans activer de ressources payantes. |
| Lakehouse | Conserver les données brutes et leur provenance, normaliser, contrôler et mettre en quarantaine, enrichir Silver, produire dimensions et faits Gold. | Les couches Delta locales et les validations existent. Vérifier les règles de qualité, leurs effets sur la quarantaine et la stabilité du rejeu. Les scripts Gold observés produisent des KPI et des tables de trajectoires, distincts du modèle dimensionnel détaillé dans le cahier des charges. Vérifier aussi l’impact des champs altitude, vitesse et cap absents de l’historique. |
| Analytics et BI | Cube Spark SQL, KPI par zone et période, vitesse, altitude, densité et alertes, restitution Power BI. | Agrégats Spark SQL et web Leaflet présents. Aucun projet Power BI, service Superset ou cube dimensionnel complet repéré. Comparer un KPI Gold au rendu sur la même date UTC et la même zone. Vérifier la couverture des indicateurs et le cap dans la vue live, absent du JSON produit par le collecteur. |
| ML | K-means MLlib et MLflow, silhouette, stabilité temporelle, interprétation, anomalies synthétiques étiquetées, lacunes temporelles et météo selon disponibilité. | Entraînement, séparation temporelle et scores Gold présents. Vérifier les volumes réellement exploitables, les métriques MLflow, les caractéristiques et les tests synthétiques. Le script échoue s’il dispose de moins de quatre segments d’entraînement ou de deux segments d’évaluation. |
| Orchestration et supervision | Airflow du chargement batch à la publication. Métriques de latence, débit, erreurs, santé et quotas, dont métriques Flink. | Le DAG commence à Silver. Prometheus cible le collecteur et lui-même. Vérifier l’import Grafana, la disponibilité des quatre séries, les métriques Flink, la fraîcheur et les quotas. |
| Gouvernance et recette | Catalogue, lignage, versionnement des schémas, RBAC, TLS, secrets hors Git, journalisation, rétention, RGPD. Démo reproductible sous Compose, rapport de 15–20 pages, soutenance de 10–15 diapositives et contributions individuelles. | Le guide et les configs donnent des éléments de traçabilité. Aucun dossier de recette ni livrable final repéré. Auditer les accès, secrets, transport, rétention et modalités de démonstration en direct et en rejeu. |

## Environnement local et prérequis

| Élément | Observation |
| --- | --- |
| Windows 11 | Maven identifie Windows 11 amd64. Le registre donne `DisplayVersion 26H2` et build `26300.10075`, avec le libellé `Windows 10 Pro`. La requête CIM a retourné « Accès refusé ». |
| Git | 2.56.1.windows.1, utilisé pour l’inspection. |
| Docker Desktop, CLI et Compose | Exécutable Desktop présent, version produit 4.99.0.245822. CLI Docker 29.9.3, Compose v5.7.0. Aucun processus Desktop/backend trouvé par nom. L’accès à la configuration utilisateur est refusé et le contexte par défaut ne trouve pas le pipe `docker_engine`. Versions serveur, backend et état des conteneurs non confirmés. |
| WSL2 | `wsl.exe` présent. `wsl --status` et `wsl -l -v` retournent `Wsl/E_ACCESSDENIED`. Version WSL, distributions et disponibilité de WSL2 non confirmées. |
| Python | Python 3.11.9 et `python -m pip` 24.1.2 disponibles. Le lanceur Windows `py` utilisé dans le guide est introuvable dans le PATH courant. La commande équivalente avec l’interpréteur détecté est `python -m http.server 8765 --bind 127.0.0.1`. Elle n’a pas été exécutée. |
| Java et Maven | OpenJDK Microsoft et `javac` détectés, Java 21.0.13.1, Maven 3.10.1. Le POM cible Java 17 et les conteneurs Flink/Airflow utilisent Java 17. La compilation locale et la présence d’un JDK 17 sur l’hôte restent à vérifier si nécessaires. |
| Outils complémentaires | Node.js 26.13.1, npm 11.20.0, uv 0.13.9 et commande VS Code détectée. La carte utilise des fichiers statiques, sans build Node déclaré. Gradle introuvable dans le PATH et aucun usage repéré. |
| Données et accès | CSV présent. Aucun répertoire Delta, checkpoint, rejeu ou MLflow local visible. Il reste à confirmer les accès OpenSky et Fabric Trial, la disponibilité de Power BI, les ressources allouées à Docker et l’accès aux registres d’images et dépôts de paquets. |

Le lanceur `py` est le seul outil explicitement appelé par le guide et confirmé introuvable dans le PATH. Python fournit le point d’entrée équivalent. L’accès au moteur Docker et la disponibilité de WSL2 restent des prérequis non confirmés pour la recette locale. La table de seuils, le connecteur CDC, la soumission Flink et l’import Grafana sont des étapes d’initialisation documentées.

## Problèmes et écarts documentaires

- Les JAR, classes et métadonnées sous `flink/target/` sont suivis. Le guide recommande de conserver les artefacts de build localement et `.gitignore` n’exclut pas ce répertoire. Vérifier la correspondance des binaires avec les sources avant tout usage.
- Le guide décrit à un endroit un arrêt sur les clés Silver conflictuelles. Le code courant arbitre d’abord les observations du flux par offset et donne priorité au flux en cas de recouvrement avec l’historique, puis échoue s’il reste des clés conflictuelles.
- Le README présente encore l’architecture comme cible et des instructions de démarrage à venir, alors que le dépôt contient déjà Compose et le guide de démarrage. Le chemin d’alertes Kafka vers Bronze dessiné dans le README diffère de l’implémentation présente.
- Le Compose déclare un mot de passe PostgreSQL de développement visible dans Git. Prometheus et Grafana utilisent des tags implicites, le collecteur installe ses paquets à chaque démarrage, et Leaflet et les tuiles cartographiques sont chargés depuis l’extérieur. Examiner l’impact sur la reproductibilité de la démo.
- Les quatre images référencées par le cahier des charges sous `audit/aerowatch_assets/` sont absentes de l’arborescence. Le diagramme Mermaid et le contenu textuel restent disponibles.
- Le prénom Mohammed est accompagné de trois graphies du nom selon le README, le guide et le plan de sprints. La graphie à retenir pour les livrables reste à confirmer.

L’étape 0 s’arrête à cet inventaire. La recette d’exécution et l’audit technique approfondi restent soumis à validation.
