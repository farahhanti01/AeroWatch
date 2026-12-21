# AeroWatch · 05A · Alternatives architecturales

Étude à la révision `3df57ab`, sans choix définitif. Le [cahier des charges](Cahier_des_charges_AeroWatch.md#L55-L74) demande Flink dans le chemin speed, Eventstreams sous réserve d'accès et une option locale. Les alternatives A/B concernent le chemin de données; C/D concernent le mode de déploiement et peuvent se combiner avec A ou B. Les exigences METAR, OurAirports, modèle dimensionnel, BI et gouvernance restent à couvrir indépendamment de ce choix. Aucune disponibilité Fabric ni BI gratuite n'est supposée. Les besoins RAM sont des estimations de l'audit 01, sans mesure nouvelle.

## A · Spark conserve le brut et matérialise les sorties Kafka de Flink

```mermaid
flowchart LR
  O["OpenSky / météo"] --> K["Kafka brut"]
  PG["PostgreSQL / CDC"] --> F["Flink"]
  K --> F
  K --> S1["Spark streaming brut"] --> BR[("Bronze brut")]
  F --> K2["Kafka enrichi / alertes / DLQ"]
  K2 --> S2["Spark matérialisation"] --> D[("Delta résultats Flink")]
  BR --> L["Silver / Gold"]
  D --> L
```

| Aspect | Étude |
| --- | --- |
| Conformité | Couvre Flink→stockage via intermédiaire Kafka/Spark en mode local, et préserve les payloads bruts. À compléter par contrats de topics, event time, fenêtres, DLQ, enrichissement et acceptation du chemin local. Eventstreams conditionnel reste à évaluer. |
| Réutilisation | Collecteur et raw topic, Spark reader/checkpoint, fichiers Delta, job Flink Broadcast State, POM, Silver, Gold, ML, DAG et web. [Spark](../ingestion/streaming/load_opensky_stream.py#L11-L38) · [Flink](../flink/src/main/java/SpeedAlerts.java#L23-L103). |
| Travail potentiel | Ajouter sorties structurées Flink et contrats, sinks Kafka, lecteur(s) Delta des sorties, checkpoints séparés par requête et table, enrichissement et relations Silver/Gold. Définir source de vérité des observations et règles de dédup. |
| Complexité | Moyenne à élevée, deux chemins et contrats supplémentaires, intégration progressive possible. |
| Risques | Deux sources peuvent compter la même observation; commits Kafka/Delta et checkpoints indépendants; replays et événements tardifs; plus de partitions et de lecteurs; double stockage. |
| Dépendances | Kafka, Flink, Spark/Delta et connecteurs déjà présents; accès METAR/OurAirports à confirmer, format et versions de connecteurs testés. |
| RAM 16 Go | Spark streaming actuel 1,5–3 Go, deuxième JVM possible 1,5–3 Go supplémentaires si requête séparée; cluster Flink env. 1,7–3,5 Go, Airflow avec Spark 2,5–5 Go. Exécution simultanée complète incertaine. Mesurer R13, étudier mutualisation ou scénarios séquentiels. |
| Coûts | Exécution locale avec outils déjà déclarés, aucun service payant envisagé. Coût disque/temps et accès internet pour images et dépendances. |
| Validation | R03–05/R08/R13 avant choix; après travaux F03 prouve même observation brute, résultat Flink conservé, alertes et DLQ persistées, fenêtres, rejeu sans double comptage. |

## B · Flink devient composant principal du speed vers Lakehouse

```mermaid
flowchart LR
  O["Collecteurs REST"] --> K["Kafka"]
  PG["PostgreSQL / CDC"] --> K
  K --> F["Flink · traitement principal"]
  F --> B[("Bronze brut préservé")]
  F --> D[("Delta enrichi / alertes via sink ou intermédiaire")]
  F --> DLQ["DLQ"]
  B --> S["Silver / Gold"]
  D --> S
```

| Aspect | Étude |
| --- | --- |
| Conformité | Plus proche du chemin speed demandé L56 et POC L102; doit préserver le brut et les métadonnées, assurer stockage Parquet/Delta et compatibilité de lecture Spark. |
| Réutilisation | Collecteur, Kafka, Debezium et sources Flink/Broadcast State, Spark batch et Lakehouse aval; Spark streaming peut rester utile pour matérialisation intermédiaire ou vérification. [Flink](../flink/src/main/java/SpeedAlerts.java#L18-L103) · [Silver](../lakehouse/build_opensky_silver.py#L14-L92). |
| Travail potentiel | Choisir sink compatible Flink/Java et Delta ou Parquet intermédiaire, définir garanties de commits et checkpoints, contrats de schéma, watermark et agrégation, adapter Silver aux sorties, assurer conservation des payloads non transformés. |
| Complexité | Élevée; dépend d'une intégration de stockage et de la sémantique reprise, avec plus de changement au chemin éprouvé de Farah. |
| Risques | Sink/versions incompatibles, gestion des fichiers et métadonnées Delta, duplication/rejeu, perte de brut, migration de schéma, charge Flink et état. Parquet seul ne fournit pas le journal Delta demandé. |
| Dépendances | Connecteur Flink/stockage compatible à confirmer localement; possibilité intermédiaire Kafka/Parquet puis Spark; accès aux dépendances d'images et bibliothèques. |
| RAM 16 Go | Peut réduire une JVM Spark streaming si aucun lecteur Spark continu nécessaire. Flink state/window/sink augmente charge variable. Airflow et Spark batch subsistent. Évaluer séparément charge état et stockage. |
| Coûts | Aucun cloud payant; temps d'intégration et disque local additionnels possibles. |
| Validation | R04/R05/R08/R13 comme référence; F03 démontre reprise, conservation brut, résultat Flink→Delta relu dans Spark et concordance KPI. Échec compatibilité du sink bloque le choix tant qu'un intermédiaire viable n'est pas démontré. |

## C · Fabric Eventstreams sous réserve de Trial

```mermaid
flowchart LR
  O["Kafka / Flink local"] --> E["Eventstreams · connexion à valider"]
  E --> B[("Bronze Delta Fabric")]
  H["Historique / Spark ou Data Factory"] --> B
  B --> S["Silver / Gold"]
  S --> BI["BI / ML"]
```

| Aspect | Étude |
| --- | --- |
| Conformité | Correspond au diagramme et chemin speed L9–29, L55–56 si Trial disponible. La connexion doit être validée; aucun accès ou compatibilité attesté. |
| Réutilisation | Collecteurs, Kafka, Debezium, Flink, logique Spark/Delta, features et KPI, Airflow si accès stockage/connexion viable. Le code est local et les chemins /app doivent être adaptés si le stockage change. [DAG](../airflow/dags/aerowatch_pipeline.py#L9-L61) · [Bronze](../ingestion/streaming/load_opensky_stream.py#L11-L38). |
| Travail potentiel | Vérifier éligibilité, durée, quotas/capacité, limitations, connectivité Eventstreams depuis Kafka/Flink, authentification hors Git, schéma, lecture Delta et intégration BI. Identifier le composant de consommation et mode batch. |
| Complexité | Élevée et dépendante de l'accès. |
| Risques | Trial indisponible/expiré, restrictions tenant, connectivité depuis réseau Docker, identifiants exposés si mal gérés, dépendance internet, écarts de chemins et versions. |
| Dépendances | Compte et accès Trial confirmés; droits et capacité disponibles; connexions compatibles testées. Aucune de ces conditions n'a été vérifiée. |
| RAM 16 Go | Certaines étapes peuvent être hébergées si Trial le permet, mais Kafka/Flink/collecteurs locaux peuvent rester nécessaires. Aucune économie RAM garantie avant mesure. |
| Coûts | Éligibilité gratuite et limites à vérifier avant activation. Toute ressource payante est exclue conformément à L74. Si gratuité ou continuité non confirmée, alternative D. |
| Validation | R01 vérifie accès et contraintes après accord de recette, sans activation payante; F03 prouve Flink→Eventstreams→Bronze puis lecture. Tester expiration ou indisponibilité et fonctionnement local de secours. |

## D · Docker Compose local complet comme secours

```mermaid
flowchart LR
  K["Kafka local"] --> F["Flink local"]
  F --> M["Intermédiaire Delta/Parquet local"]
  H["Spark batch / brut"] --> B[("Delta local")]
  M --> B
  B --> A["Airflow / Spark / MLflow"]
  A --> BI["Exports et BI"]
  F --> G["Prometheus / Grafana"]
```

| Aspect | Étude |
| --- | --- |
| Conformité | Alternative de secours explicitement prévue L56/L74, si accès Fabric impossible. Obligations de traitement Flink, stockage, enrichissement, qualité, cube, BI, ML et monitoring restent applicables. D nécessite une stratégie A ou B pour les résultats Flink. |
| Réutilisation | Les 11 services, montages locaux, DAG, scripts, web, métriques et guide. [Compose](../compose.yaml#L1-L144). |
| Travail potentiel | Compléter chemin Flink→stockage local, sources météo/référentiel, contrôles, modèle dimensionnel, monitoring, initialisation et documentation de bout en bout. Clarifier support BI gratuit accessible (Power BI si disponible ou équivalence approuvée). |
| Complexité | Moyenne à élevée selon A/B, moins de dépendance à la plateforme cloud, nombreuses étapes d'exploitation locales. |
| Risques | Moteur Docker/WSL2 inaccessible au pré-audit, pics mémoire, persistance volumes et droits montages, résolution images/paquets, couverture OpenSky et aide de reprise enregistrée à préparer. |
| Dépendances | Windows 11, Docker Desktop/WSL2 accessibles, Git, Python et Java compatibles, images/dépendances, données et accès OpenSky confirmés. |
| RAM 16 Go | Audit 01 estime 9,3–19,7 Go en cumul simultané théorique avant Windows/WSL. Mesurer R13, dissocier batch/streaming/CDC/ML si nécessaire; démonstration intégrée finale doit avoir un scénario réaliste. |
| Coûts | Pas de ressource payante proposée. Disponibilité locale des outils/éventuel support BI à confirmer; coût disque et temps machine. |
| Validation | R00 préalable, R02–15 recette du socle existant, F01–09 selon écarts retenus, parcours complet local et rejeu contrôlé. |

## Comparaison et portes de décision

| Critère | A | B | C | D |
| --- | --- | --- | --- | --- |
| Préservation ingestion Farah | Très forte | Forte sur batch/aval; rôle streaming à revoir | Logique réutilisable, stockage local à adapter | Très forte via A ou B |
| Risque intégration stockage | Moyen (Spark Delta existant) | Élevé (sink ou intermédiaire) | Inconnu, accès et connectivité | Dépend de A/B |
| Dépendance Trial | Aucune pour local | Aucune pour local | Déterminante | Aucune |
| Risque mémoire hiérarchique | Deux lecteurs possibles | État Flink/sink | Répartition inconnue | Concurrence des services |
| Preuve discriminante | Sorties Flink persistées et absence de doublon | Sink compatible et reprise sans perte de brut | Trial, gratuité, connectivité, lecture Delta | Démo locale dans 16 Go |

Les décisions nécessitent les résultats de R00 (moteur), R03–05 (Kafka/Spark/CDC), R08 (rejeu), R09–12 (KPI/ML/UI/Grafana) et R13 (mémoire). Si Trial non disponible ou non compatible, le cahier prévoit le secours local. Si la restitution Power BI n'est pas disponible gratuitement, l'équivalence doit être validée pédagogiquement. Le choix A/B dépend des garanties de reprise et du coût de réutilisation réellement mesurés. Aucune option n'est sélectionnée ici.

