# AeroWatch · 06A · Résultats et preuves

Recette 17–18 décembre 2026, commit de référence 3df57ab. Les fichiers de preuves correspondent aux commandes de recette effectuées dans le projet Compose aerowatch-recette. Les entrées réelles sont les données historiques livrées et les observations OpenSky collectées le 17. Les tests synthétiques sont indiqués séparément. Aucun nouvel appel OpenSky le 18 décembre.

## R00 à R04 · Infrastructure et ingestion

| Test | Commandes exécutées / entrées | Mesures et preuve |
| --- | --- | --- |
| R00 | docker version, docker info, wsl -l -v, docker compose config --services, CIM Windows, python --version, java -version | Moteur Desktop Linux 29.9.3; WSL2 actif; Ryzen 7 8845HS 8C/16T; 16 Go installés, Docker 7,377 Gio; disque libre ~766 Gio, ports prévus disponibles. [R00](evidence/R00_environnement.txt) |
| R01 | git shortlog -sn --all, git ls-files docs | Historique sous deux alias Farah, documentation existante; fiche et validation professeur non établies. [Auteurs](evidence/R01_auteurs.txt) |
| R02 | docker compose -p aerowatch-recette run --rm --no-deps spark avec spark-submit, Delta 3.2.0 et chargement batch deux fois; verifier_delta.py batch | CSV SHA-256 1733be23ab285f714a17deeb2886282e76e6289806d17dc1f61ab5d7b012f017; 267 520 lignes, 8 colonnes Bronze, métadonnées toutes renseignées; EXCEPT ALL bidirectionnel 0, empreinte métier stable. Versions 0/1. [Statique](evidence/R02_R05_static.json), [1](evidence/R02_batch_1.json), [2](evidence/R02_batch_2.json), [temps](evidence/R02_execution.txt) |
| R03 | Un GET OpenSky de vérification, docker compose up -d kafka collector, kafka-topics create/describe, kafka-get-offsets, lecture positions.json, test consumer sans afficher ICAO24 | Probe HTTP 200, 14 états; collecte réelle 65 puis 23 autres pour R12. Partition 0, facteur réplication 1. JSON state de longueur 17, position_time/coordonnées renseignés, 16 messages et zéro erreur dans métriques initiales. [Probe](evidence/R03_api_probe.json), [Topic](evidence/R03_topic.txt), [Collecte](evidence/R03_collector_final.log), [message](evidence/R03_message_metrics.txt), [second cycle](evidence/R03_live_second.json) |
| R04 | docker compose up/start/stop spark-stream, cache Ivy runtime, verifier_delta.py stream trois fois, republication du message offset 0 via console consumer/producer | Avant 65, après restart 65 (même fingerprint), après republication 66; offsets 0–65 uniques, versions 2/2/3; 201,33 s. Au 18 décembre rattrapage des 23 messages stockés, commit checkpoint 4 et prochain offset 89. Bronze version 4, 89 lignes. [Avant](evidence/R04_before.json), [après](evidence/R04_after_restart.json), [rejeu](evidence/R04_after_replay.json), [résultat](evidence/R04_result.json), [rattrapage](evidence/R04_resume_catchup.json) |

## R05 · CDC et Flink

Prérequis Kafka, PostgreSQL, Connect et Flink 1.20 Java 17, JAR livré. Tentative initiale le 17 décembre, table/wal créés mais HTTP 404 transitoire lors de l'interrogation du statut après enregistrement. Le 18 décembre réutilisation du connecteur et de la base, sans réinitialiser de topic.

Commandes effectivement effectuées : docker compose start kafka postgres connect; GET /connectors et /connectors/alert-rules/status; psql SHOW wal_level et SELECT; docker compose up -d flink-jobmanager flink-taskmanager; kafka-topics create topic test; docker compose cp du JAR et flink run -d; UPDATE seuil à 220 et 250, publication de l'observation synthétique à 230 sur opensky.states.alert-test, observation des logs; DELETE sur règle isolée, INSERT restauration à 250, resoumission JAR, lecture des événements CDC par console consumer. Un TaskManager, deux slots.

| Sous-test | Attendu | Observation |
| --- | --- | --- |
| CDC snapshot/update | r/u et seuil numérique | r=250; u=220,250,220 |
| Alerte dynamique | ALERTE 230>220, OK 230<250, même JobID | Réussi le 18 déc 11:47:20Z et 11:47:26Z, job 7866c19c20f9e508d20bfbe36216b9b7 |
| Suppression | Événement d et règle invalidée sans crash | d reçu, puis tombstone null provoque NPE SimpleStringSchema.deserialize, statut FAILED |
| Réinsertion | c=250 | Événement c=250 reçu |
| Reprise | Nouveau job actif, seuil 250, OK | Job 6689cf9839fde89203454bfe3a106766 FAILED à la relecture depuis earliest; pas de décision OK après redémarrage |

La phase nominale est PASS; cycle CDC complet FAIL. Durée 250 s pour la reprise, incluant deux délais d'attente. Le JAR est testé directement; SHA-256 de l'archive et différence des classes vérifiés par ZIP/javap. Reconstruction isolée considérée pour la phase de développement, non nécessaire à la recette du binaire livré.

Preuves [connecteur](evidence/R05_resume_connector.json), [résultat](evidence/R05_resume_result.json), [logs synthétiques](evidence/R05_resume.log), [exception suppression](evidence/R05_delete_exception.json), [états des jobs](evidence/R05_restart_jobs.json), [exception reprise](evidence/R05_restart_exception.json), [binaires](evidence/R02_R05_static.json), [javap](evidence/R05_javap_comparison.json).

## R06, R07, R09, R10 · Socle Lakehouse initial

Commande commune : docker compose -p aerowatch-recette run --rm --no-deps spark, spark-submit local[2] avec Delta 3.2.0 et cache Ivy dans data/raw/recette-ivy. Les scripts exécutés sont build_opensky_history_silver, build_opensky_stream_silver, test_opensky_quarantine, build_opensky_silver --test-reconciliation, build_opensky_silver, build_opensky_gold, build_opensky_gold_zones, build_opensky_trajectory_segments, verifier_delta.py lakehouse, export_dashboard.py 2026-12-17.

| Table / contrôle | Résultat initial (Bronze 1/3) |
| --- | ---: |
| Bronze historique | 267 520 |
| Bronze flux | 66 |
| Silver historique propre | 267 520 |
| Silver flux filtré | 66 |
| Quarantaines réelles | 0 + 0 |
| Quarantaine synthétique latitude 95 | 0 accepté, 1 rejet |
| Silver commune | 267 345 (267 280 historiques, 65 flux) |
| Clés répétées / coordonnées invalides | 0 / 0 |
| Intersection de clés historique/flux sur données réelles | 0 |
| Test synthétique priorité du flux | Réussi |
| Gold heures | 667 |
| Gold heure-cellule | 5065 |
| Différence indépendante Gold vs agrégat Silver | 0 pour les deux |
| Segments | 253 712 |
| Segments complets | 40 |
| Train / test | 31 / 0 |
| Scores / run MLflow | Non disponibles sur le socle initial |

Preuves [temps d'exécution](evidence/R06_R07_R09_execution.txt), [historique](evidence/R06_execution.txt), [contrôle table et KPI](evidence/R09_lakehouse.json). Le test de latitude et la collision synthétique sont des tests isolés. Les volumes correspondent aux données réelles et à un unique rejeu volontaire. Rattrapage ultérieur à Bronze flux 89 en vue de R08/R10.

## R11 · Web

Serveur Python hôte sur 127.0.0.1:8765, GET JSON, Edge headless en profil isolé et agrégation du DOM. Le 17, le mode live a affiché 16 appareils/16 marqueurs et le message d'absence d'export historique. Le 18, le snapshot existant a rendu 65 positions/25 appareils (25 marqueurs, 18 appareils avec trajectoire, un créneau horaire), identiques au contrôle indépendant Delta. Date UTC 2026-12-17; aucun segment noté à cette date dans cette version. Le snapshot et le fichier live ont des périmètres temporels distincts. [HTTP](evidence/R11_live_http.json), [DOM live](evidence/R11_browser_live.json), [DOM snapshot](evidence/R11_resume_snapshot.json).

## R12 · Supervision

Prometheus et Grafana exacts démarrés, datasource Prometheus configurée et import via API dashboard v2 du JSON original (quatre éléments). Deux cycles réels supplémentaires pendant le monitoring, collector arrêté ensuite. Requêtes Prometheus HTTP et proxy Grafana effectives, deux cibles UP.

| Panneau | Prometheus | Proxy Grafana |
| --- | ---: | ---: |
| Débit messages/min | 0,6285036 | 0,6341673 |
| Temps depuis dernière publication (s) | 46,72265 | 49,78265 |
| Erreurs de collecte après restart | 0 | 0 |
| Rejets Silver flux | 0 | 0 |

Différences de temps dues aux requêtes successives. Le panneau débit repose sur rate sur 15 minutes. Les valeurs sont celles du 17 décembre autour de 22:59 UTC, non des mesures actuelles. [Targets](evidence/R12_targets.json), [PromQL](evidence/R12_promql.json), [proxy Grafana](evidence/R12_grafana_proxy.json), [import](evidence/R12_grafana_import.json).

## R13, R14

Mémoire échantillonnée par docker stats tout au long des traitements initiaux et au groupe CDC. Des pics et l'état final figurent dans le rapport 06. Gouvernance : vérification des exclusions Git, catalogue Delta et provenance, constat d'un secret de développement suivi (compose.yaml L73), sans reproduction de sa valeur. [Série initiale](evidence/R13_memory.txt), [Série reprise](evidence/R13_resume_memory.txt), [Exclusions](evidence/R14_ignored_paths.txt).

## R06 et R08 · Premier DAG stable (Bronze 1/4)

Après échec initial de cache Ivy partagé, utilisation de l'image originale Airflow et cache interne, droits groupe sur sorties générées. Déclenchement par docker compose exec -T airflow python /app/audit/evidence/airflow_recipe_trigger.py recette-stable-20261218-1 2026-12-17. État vérifié dans SQLite en lecture seule, contrôle indépendant avec verifier_delta.py lakehouse.

| Tâche | État | Durée s |
| --- | --- | ---: |
| build_opensky_history_silver | success | 28,00 |
| build_opensky_stream_silver | success | 26,75 |
| build_opensky_silver | success | 40,40 |
| validate_opensky_silver | success | 28,23 |
| build_opensky_gold | success | 20,74 |
| build_opensky_gold_zones | success | 20,99 |
| build_opensky_trajectory_segments | success | 25,00 |
| train_opensky_kmeans | success | 33,56 |
| export_dashboard | success | 22,01 |

Run 1 de 11:55:49 à 12:00:23 UTC. Silver 267 368, 0 répétition, 89 flux filtrées, 0 rejet, GX 9/9 et contrôle négatif réussi. [États](evidence/R08_stable1_states.json), [Logs agrégés](evidence/R08_stable1_metrics.log), [Vérifications Delta](evidence/R08_stable1_delta.json).

## R10 · Premier run réel

253 727 segments au total, 55 complets sur les quatre features, train 43 et test 7. Cinq segments traversent la coupure et n'entrent dans aucun des deux ensembles. Silhouette entraînement k2=0,7547, k3=0,6641, k4=0,7563, sélection k=4. Silhouette récente indisponible, un seul groupe prédit sur les sept segments. 7 scores de distance sont produits; aucune valeur de silhouette test n'est inventée. Tracking MLflow run 7e91120de2714801854856f5d60dc222, fichiers metrics/params présents. Avertissement MLflow Git SHA non disponible dans le conteneur; la révision est documentée dans le rapport. [Log](evidence/R10_resume_ml_first.txt), [UI](evidence/R10_mlflow_ui.json).

## Second DAG et comparaison finale

Run recette-stable-20261218-2 de 12:01:50 à 12:06:05 UTC, neuf tâches success. Deux contrôles indépendants ont retourné code 0. [Exécution](evidence/R08_stable_execution.txt), [États 2](evidence/R08_stable2_states.json), [Métriques 2](evidence/R08_stable2_metrics.log), [Delta 2](evidence/R08_stable2_delta.json).

Le contrôle comparatif vérifie les versions/empreintes Bronze, nombres et empreintes Silver/Gold/scores, absence de doublons, divergences des agrégats, résumé du dashboard et métriques MLflow. Toutes les empreintes testées sont identiques et les différences agrégées sont nulles. Rapport machine lisible [R08_R10_comparison.json](evidence/R08_R10_comparison.json). Les deux scores de silhouette test sont absents par conception sur cette partition (un seul cluster prédit). Les deux runs MLflow sont FINISHED, metrics égales au double exact, API réelle du serveur local [runs](evidence/R10_mlflow_runs.json).

Le rendu final de la carte, contrôlé via HTTP et Edge headless, affiche 88 positions, 33 appareils et 24 trajectoires, dernier relevé 22:58:16 UTC et score 1,5902 arrondi. Le Gold horaire de 22h contient 88 positions et 33 appareils, conforme au JSON et au résumé de Silver. [Preuve DOM](evidence/R11_final_snapshot.json).

La relecture historique des quatre métriques Prometheus au même instant montre leur persistance après arrêt/restart [relecture](evidence/R12_resume_historical.json). Le constat final du scénario local démontre le parcours opérationnel existant et les cinq HTTP 200 [interfaces](evidence/R15_endpoints_final.json). Les mesures mémoire finales et pics [R13 final](evidence/R13_final_memory.txt), [pics](evidence/R13_peaks_final.json) et [OOM](evidence/R13_oom_states.txt) concernent le scénario séquencé, aucune saturation/OOM observée sur conteneurs inspectés.

Verdicts finaux et synthèse chiffrée dans [06](06_RAPPORT_TESTS.md#verdict-final-des-16-scénarios).
