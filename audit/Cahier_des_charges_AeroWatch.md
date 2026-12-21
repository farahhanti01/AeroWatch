# AeroWatch — Cahier des charges technique
**Real-Time Aviation Intelligence & Predictive Analytics Platform**

> Projet académique de 6 semaines · Trinôme · Architecture Lambda + Medallion · Microsoft Fabric (sous réserve d’accès)

## Architecture globale (Mermaid)
```mermaid
flowchart TD
    O[OpenSky REST] --> P[Python Poller]
    W[METAR API] --> P2[Weather Collector]
    PG[(PostgreSQL Rules)] --> D[Debezium CDC]
    P --> K[(Apache Kafka)]
    P2 --> K
    D --> K
    K --> F[Apache Flink]
    F --> E[Fabric Eventstreams]
    H[Historical Datasets / CSV] --> B[Spark Batch / Data Factory]
    E --> BR[(Delta Bronze)]
    B --> BR
    BR --> Q[Great Expectations]
    Q --> SI[(Delta Silver)]
    SI --> GO[(Delta Gold)]
    GO --> SQL[Spark SQL Cube]
    GO --> ML[Spark MLlib / MLflow]
    SQL --> BI[Power BI]
    ML --> BI
    F -.metrics.-> G[Prometheus / Grafana]
    A[Airflow] -.orchestrates.-> B
    A -.orchestrates.-> ML
```

## Diagrammes détaillés

### Pipeline streaming / CDC
![Pipeline streaming / CDC](aerowatch_assets/streaming.png)

### Lakehouse Bronze / Silver / Gold
![Lakehouse Bronze / Silver / Gold](aerowatch_assets/medallion.png)

### Orchestration et Machine Learning
![Orchestration et Machine Learning](aerowatch_assets/mlops.png)

## 1. Contexte et problématique
AeroWatch est une plateforme décisionnelle Big Data qui centralise des observations aéronautiques, des conditions météorologiques et des référentiels d’aéroports. Elle permet l’analyse historique et quasi temps réel du trafic et l’identification de comportements atypiques. Il s’agit d’un outil académique d’aide à l’analyse, non d’un dispositif de sécurité aérienne certifié.

## 2. Objectifs et périmètre
Collecter des observations OpenSky, enrichir avec METAR et OurAirports, traiter les flux avec Kafka/Flink, stocker les données dans Delta Lake Bronze/Silver/Gold, exposer un cube Spark SQL, entraîner un modèle MLlib, orchestrer avec Airflow, présenter les KPI avec Power BI et surveiller l’infrastructure avec Grafana. Le MVP couvre une zone géographique limitée et des observations effectivement disponibles.

## 3. Exigences du professeur
Projet en trinôme ; sujet à valider via une fiche d’une page ; données réelles ou réalistes et volumétrie justifiant un traitement distribué ; au moins une source en flux ou CDC ; batch et temps réel ; Lambda ou Kappa justifiée ; Delta Lake ou Iceberg avec Bronze/Silver/Gold ; Great Expectations ; cube Spark SQL ; modèle Spark MLlib ; Airflow et MLflow ; Superset ou équivalent et Grafana ; catalogue, sécurité, RGPD ; démonstration Docker Compose. Livrables : dépôt Git, rapport de 15–20 pages, soutenance de 10–15 diapositives, démonstration et contributions individuelles.

## 4. Sources de données
OpenSky REST /states/all : positions, vitesse, altitude, direction, par interrogation périodique sous quota. OpenSky datasets : historique à confirmer et/ou observations archivées par notre collecteur dès S1. Aviation Weather Center : METAR via API. OurAirports : référentiels CSV. PostgreSQL : règles et zones suivies ; Debezium publie leurs modifications en CDC. Attention : les instantanés OpenSky ne constituent pas un flux natif et ne garantissent pas la couverture exhaustive du trafic.

## 5. Architecture Lambda
Chemin batch : fichiers historiques, CSV et API → Data Factory/Spark → Bronze. Chemin speed : collecteurs REST et Debezium → Kafka → Flink → Eventstreams → Bronze. Les chemins sont réconciliés en Silver/Gold à l’aide de clés d’observation et de fenêtres temporelles. La connexion Eventstreams doit être validée en semaine 2 ; alternative de secours : écrire des fichiers Parquet/Delta via un composant intermédiaire.

## 6. Ingestion et traitement streaming
Topics : aviation.opensky.raw, aviation.weather.raw, aviation.cdc.rules, aviation.flights.enriched, aviation.alerts, aviation.dlq. Le collecteur gère quotas, retry/backoff, erreurs et horodatages. Flink réalise déduplication, event-time, watermarks, agrégations 5/15/60 min, règles d’alerte et publication des événements enrichis. Le CDC permet de modifier les règles sans redéployer le collecteur.

## 7. Lakehouse et qualité
Bronze conserve les payloads originaux et leurs métadonnées. Great Expectations vérifie schémas, plages latitude/longitude, types, valeurs nulles et unicité ; les lignes invalides vont en quarantaine. Silver normalise, déduplique et enrichit les observations avec les référentiels et la météo. Gold contient dim_time, dim_region, dim_airport, dim_aircraft, fact_flight_observation, fact_air_traffic_hourly et fact_flight_anomalies. Une observation d’avion ne correspond pas nécessairement à un vol commercial distinct.

## 8. Analytics et Machine Learning
Cube Spark SQL : nombre d’ICAO24 distincts observés par période et zone, distribution d’altitude, vitesse moyenne, densité et alertes. Spark MLlib : K-Means sur variabilité de vitesse, changement d’altitude, direction, lacunes temporelles et météo disponible. Évaluation : silhouette, stabilité temporelle, interprétation des clusters et tests sur anomalies synthétiques étiquetées. Les scores signalent des atypies, pas des dangers avérés.

## 9. Orchestration, BI et supervision
Airflow pilote chargements batch, validations, transformations Silver/Gold, features, entraînement et publication. Flink reste un service continu. MLflow conserve expériences et métriques. Power BI présente les KPI, courbes et cartes si disponibles. Prometheus et Grafana suivent latence, débit, erreurs, santé des collecteurs et quotas API.

## 10. Gouvernance et sécurité
Catalogue de tables et lignage documenté, schémas versionnés, RBAC, HTTPS/TLS, secrets hors Git, journalisation, règles de rétention et revue RGPD. Les identifiants d’avions ne sont pas nécessairement anonymes après enrichissement ; limiter les données collectées et éviter les informations de propriétaires non nécessaires.

## 11. Faisabilité, coûts et risques
Fabric Trial : vérifier l’éligibilité, la durée, les capacités et les éventuelles restrictions avant usage ; ne pas activer de ressources payantes. Prévoir un mode local Docker Compose pour démontrer les briques imposées si Fabric est indisponible. Risques prioritaires : quotas OpenSky, historique accessible, connectivité Flink–Fabric, RAM disponible, labels ML absents. Réduire le périmètre au MVP plutôt que multiplier les services sans intégration.

## 12. Répartition du trinôme
Membre A — ingestion et streaming : API, Kafka, Debezium, Flink. Membre B — Lakehouse, qualité, Spark SQL et MLlib. Membre C — Airflow, MLflow, Power BI, Grafana, gouvernance. Tous : tests intégrés, documentation, démonstration et revue de code.

## 13. Planning de 6 semaines
S1 : validation sujet, accès Fabric, test historique, collecteur OpenSky → Kafka. S2 : météo, CDC, Flink et preuve de connexion Fabric. S3 : Bronze/Silver/Gold et Great Expectations. S4 : cube Spark SQL, features, MLlib, MLflow. S5 : Airflow, Power BI, Grafana, gouvernance. S6 : intégration, scénarios de démonstration, rapport et soutenance.

## 14. Critères d’acceptation
Démontrer une observation OpenSky ingérée dans Kafka ; traitement Flink ; modification PostgreSQL transmise via CDC ; chargement batch et speed dans Delta ; tests Great Expectations ; agrégations Gold ; modèle MLlib évalué dans MLflow ; DAG Airflow ; KPI Power BI ; métriques Grafana ; scénario local reproductible.

## 15. Sources et références
Cahier des charges du professeur : https://docs.google.com/document/d/1ysRJHZCamnFjL7bNGs5LGCVaPHg318FA/edit
OpenSky API : https://openskynetwork.github.io/opensky-api/rest.html
OpenSky Data : https://opensky-network.org/data/
Aviation Weather API : https://aviationweather.gov/data/api/
OurAirports : https://ourairports.com/data/
Microsoft Fabric : https://learn.microsoft.com/en-us/fabric/
Apache Flink : https://flink.apache.org/
Delta Lake : https://docs.delta.io/
Great Expectations : https://docs.greatexpectations.io/

## Architecture complète (image)
![Architecture globale](aerowatch_assets/architecture_globale.png)

## Prérequis d’implémentation
- Docker Desktop, Git, Python 3.11+, Java compatible Flink/Spark, compte Fabric Trial vérifié.
- Ne pas publier les secrets ou les identifiants de connexion.
- Première preuve de concept : OpenSky → Kafka → Flink → stockage.
