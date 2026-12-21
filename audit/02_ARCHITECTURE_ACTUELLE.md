# AeroWatch · 02 · Architecture actuelle

Schémas dérivés du code à `3df57ab`. Les flèches décrivent les relations déclarées, sans validation d’exécution. Les étapes manuelles signalent les points de raccordement prévus dans le guide. Les preuves et limites sont détaillées dans [01_AUDIT_TECHNIQUE.md](01_AUDIT_TECHNIQUE.md).

## 1. Architecture globale

```mermaid
flowchart LR
    CSV["CSV historique"] --> BATCH["Spark batch"]
    BATCH --> BH[("Delta Bronze historique")]
    API["OpenSky REST"] --> COL["Collecteur Python"]
    COL --> K["Kafka · opensky.states.raw"]
    K --> SS["Spark Structured Streaming"]
    SS --> BS[("Delta Bronze streaming")]
    PG[("PostgreSQL · alert_rules")] --> CDC["Debezium Connect"]
    CDC --> CK["Kafka · aerowatch.public.alert_rules"]
    K --> F["Flink SpeedAlerts"]
    CK --> F
    F --> LOG["Logs TaskManager"]
    BH --> A["DAG Airflow · Silver à export"]
    BS --> A
    A --> J["dashboard.json"]
    COL --> L["positions.json"]
    J --> W["Page web Leaflet"]
    L --> W
    COL --> P["Prometheus"]
    P --> G["Grafana · import manuel"]
```

[Compose](../compose.yaml#L1-L144) · [DAG](../airflow/dags/aerowatch_pipeline.py#L19-L61) · [CDC](../Guide_reprise_AeroWatch.md#L204-L260) · [Flink](../flink/src/main/java/SpeedAlerts.java#L18-L50) · [Web live](../web/dashboard.js#L207-L248) · [Web snapshot](../web/dashboard.js#L26-L51) · [Scrape](../monitoring/prometheus.yml#L1-L11)

## 2. Pipeline batch

```mermaid
flowchart LR
    C["CSV · six colonnes"] --> R["Spark CSV · chaînes"]
    R --> M["Ajout source_file et ingested_at"]
    M --> B[("bronze/opensky_history · overwrite")]
    B --> T["Typage epoch/coordonnées · UTC"]
    T --> V{"motif_rejet présent ?"}
    V -->|Oui| Q[("quarantine/opensky_history")]
    V -->|Non| S[("silver/opensky_history")]
```

[Ingestion](../ingestion/batch/load_opensky_history.py#L4-L23) · [Silver historique](../lakehouse/build_opensky_history_silver.py#L12-L59)

## 3. Pipeline streaming

```mermaid
flowchart LR
    API["OpenSky REST"] --> C["Collecteur · temporisation par cycle"]
    C --> K[("Kafka · opensky.states.raw")]
    C -->|Cycle entièrement confirmé| J["positions.json"]
    K --> S["Spark Kafka · micro-lots 10 s"]
    S <-->|Progression du flux| P[("Checkpoint")]
    S --> D[("bronze/opensky_stream · append")]
    D --> T["Parsing du vecteur et filtres Silver"]
    T --> V[("silver/opensky_stream")]
    T --> Q[("quarantine/opensky_stream")]
    T --> R["stream_rejects.txt"]
```

[Collecteur](../ingestion/streaming/collect_opensky.py#L10-L104) · [Source Spark](../ingestion/streaming/load_opensky_stream.py#L11-L38) · [Silver flux](../lakehouse/build_opensky_stream_silver.py#L8-L66)

## 4. PostgreSQL, Debezium et Flink

```mermaid
flowchart LR
    PG[("PostgreSQL · alert_rules")] -->|WAL logique| D["Connect · pgoutput, enregistré par REST"]
    D --> K["Kafka · aerowatch.public.alert_rules"]
    K -->|earliest| B["État diffusé · high_speed"]
    O["Kafka · opensky.states.raw"] -->|latest| F["Comparaison vitesse et seuil"]
    T["Kafka · opensky.states.alert-test"] -->|latest| F
    B --> F
    B --> L["stdout TaskManager · règle active"]
    F --> L
```

[DDL et connecteur manuels](../Guide_reprise_AeroWatch.md#L204-L260) · [Topologie et sorties](../flink/src/main/java/SpeedAlerts.java#L18-L103)

## 5. Architecture Medallion

```mermaid
flowchart TD
    BH[("Bronze historique")] --> SH[("Silver historique")]
    BH --> QH[("Quarantaine historique")]
    BS[("Bronze flux")] --> SS[("Silver flux")]
    BS --> QS[("Quarantaine flux")]
    SH --> M["Priorité au flux · unicité de clé"]
    SS --> M
    M --> S[("Silver observations")]
    S --> GX["Great Expectations · contrôle"]
    S --> GH[("Gold KPI horaires")]
    S --> GZ[("Gold KPI horaire-zone")]
    S --> SG[("Gold segments")]
    SG --> GS[("Gold scores K-means")]
    S --> J["Export dashboard.json"]
    GH --> J
    GS -->|Si table et segment du jour| J
```

Les flèches représentent des dépendances de données. L’ordonnancement des lectures Gold après GX figure dans le DAG. [Silver batch](../lakehouse/build_opensky_history_silver.py#L12-L59) · [Silver flux](../lakehouse/build_opensky_stream_silver.py#L8-L66) · [Réconciliation](../lakehouse/build_opensky_silver.py#L14-L92) · [GX](../lakehouse/validate_opensky_silver.py#L7-L60) · [Gold horaire](../lakehouse/build_opensky_gold.py#L14-L29) · [Gold zones](../lakehouse/build_opensky_gold_zones.py#L13-L39) · [Segments](../lakehouse/build_opensky_trajectory_segments.py#L14-L51) · [Scores](../lakehouse/train_opensky_kmeans.py#L108-L119) · [Export](../lakehouse/export_dashboard.py#L21-L87)

## 6. Pipeline Machine Learning

```mermaid
flowchart LR
    S[("Silver observations")] --> P["Paires consécutives · 1 à 900 s"]
    P --> G[("Gold segments")]
    G --> C["Quatre features · dropna"]
    C --> T["Coupure temporelle · quantile 0,8"]
    T --> TR["Train · fins avant coupure"]
    T --> TE["Test · débuts à partir de la coupure"]
    TR --> A["Assemblage et scaler ajusté sur train"]
    TE --> V["Vecteurs test mis à l'échelle"]
    A --> V
    A --> K["K-means 2/3/4 · seed 42"]
    K --> M["Sélection silhouette train"]
    V --> E["Prédictions et silhouette test si calculable"]
    M --> E
    M --> L["Tracking MLflow local"]
    E --> L
    E --> D["Distance euclidienne au centre"]
    D --> O[("Gold scores du test")]
```

[Features des segments](../lakehouse/build_opensky_trajectory_segments.py#L19-L62) · [Découpage, entraînement et tracking](../lakehouse/train_opensky_kmeans.py#L17-L119)

## 7. DAG Airflow

```mermaid
flowchart TD
    B1[("Bronze historique · entrée déjà chargée")] -.-> T1
    B2[("Bronze flux · entrée déjà chargée")] -.-> T2
    T1["build_opensky_history_silver"] --> T2["build_opensky_stream_silver"]
    T2 --> T3["build_opensky_silver"]
    T3 --> T4["validate_opensky_silver"]
    T4 --> T5["build_opensky_gold"]
    T5 --> T6["build_opensky_gold_zones"]
    T6 --> T7["build_opensky_trajectory_segments"]
    T7 --> T8["train_opensky_kmeans"]
    T8 --> T9["export_dashboard"]
```

Les flèches pleines sont les dépendances Airflow. Les deux pointillés indiquent les entrées externes. [DAG](../airflow/dags/aerowatch_pipeline.py#L19-L61) · [Entrée historique](../lakehouse/build_opensky_history_silver.py#L12-L15) · [Entrée flux](../lakehouse/build_opensky_stream_silver.py#L8-L11)

## 8. Restitution web

```mermaid
flowchart LR
    S[("Silver observations")] --> E["Export par date UTC"]
    H[("Gold KPI horaires")] --> E
    M[("Gold scores")] --> E
    E --> D["dashboard.json"]
    D -->|Chargement de la page| W["Page web"]
    W --> KPI["Compteurs Silver, barres Gold et segment noté"]
    W --> MAP["Carte, liste et détails"]
    C["Collecteur Python"] --> J["positions.json"]
    J -->|Toutes les 15 s environ en mode live| MAP
    CDN["CDN Leaflet"] --> W
    OSM["Tuiles OpenStreetMap"] --> MAP
    H --> A["Export autonome opensky_hourly_kpis.json"]
```

[Export principal](../lakehouse/export_dashboard.py#L21-L88) · [Export autonome](../lakehouse/export_opensky_gold.py#L8-L35) · [Collecteur](../ingestion/streaming/collect_opensky.py#L36-L69) · [Web snapshot et fond](../web/dashboard.js#L26-L69) · [Live et graphique](../web/dashboard.js#L207-L265) · [CDN](../web/index.html#L36-L37)

## 9. Infrastructure Docker et monitoring

```mermaid
flowchart TD
    subgraph compose["Réseau Compose implicite"]
        S["spark"]
        SS["spark-stream"]
        K["kafka"]
        C["collector · 8000 interne"]
        PG["postgres"]
        D["connect"]
        JM["flink-jobmanager"]
        TM["flink-taskmanager"]
        A["airflow"]
        P["prometheus"]
        G["grafana"]
        C --> K
        K --> SS
        K --> D
        PG --> D
        JM --> TM
        C -->|Métriques| P
        P -->|Source configurée à l'import| G
        P -->|Autoscrape| P
    end
    R[("Dépôt Windows · CSV, Delta, checkpoints")] --- S
    R --- SS
    R --- A
    R ---|RO et bind live RW| C
    A --- VA[("airflow_state")]
    P --- VP[("prometheus_data")]
    G --- VG[("grafana_data")]
    H["Hôte · loopback"] -->|8081| JM
    H -->|8082| A
    H -->|8083| D
    H -->|9090| P
    H -->|3000| G
    RC["stream_rejects.txt dans le bind /app"] --> C
```

Les flèches internes Kafka/Connect et JobManager/TaskManager représentent les relations de services et de données déclarées. [Compose](../compose.yaml#L1-L144) · [Scrape](../monitoring/prometheus.yml#L1-L11) · [Compteur Silver](../lakehouse/build_opensky_stream_silver.py#L58-L66) · [Lecture métrique](../ingestion/streaming/collect_opensky.py#L107-L120) · [Import](../Guide_reprise_AeroWatch.md#L34-L40)

