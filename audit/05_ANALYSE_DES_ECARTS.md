# AeroWatch · 05 · Analyse des écarts

Révision `3df57ab`. Référence [cahier des charges](Cahier_des_charges_AeroWatch.md) et [matrice 04](04_MATRICE_CONFORMITE_CDC.md). Comparaison statique avec [architecture réelle 02](02_ARCHITECTURE_ACTUELLE.md). Les résultats du guide restent déclarés jusqu’à la recette.

## Architecture et interfaces

```mermaid
flowchart LR
  subgraph actuel["Chemins présents"]
    H["Historique CSV"] --> B["Spark batch"] --> BH[("Bronze historique")]
    O["OpenSky"] --> K["Kafka opensky.states.raw"] --> SS["Spark streaming"] --> BS[("Bronze flux")]
    PG["PostgreSQL"] --> CDC["Debezium"] --> F["Flink seuil"]
    K --> F --> LOG["Logs"]
    BH --> S["Silver commune"]
    BS --> S --> G["Gold KPI et ML"]
    G --> E["Export JSON / Leaflet"]
  end
  subgraph demande["Chemins demandés"]
    H2["Historique / CSV / API"] --> B2["Spark ou Data Factory"] --> BR[("Bronze")]
    O2["OpenSky / METAR / CDC"] --> K2["Kafka contractuel"] --> F2["Flink enrichissement, fenêtres, alertes"]
    F2 --> F3["Eventstreams si Trial ou intermédiaire local"] --> BR
    BR --> Q2["Qualité / Silver enrichie"] --> G2["Gold dimensions / faits"]
    G2 --> BI["Cube / ML / Power BI"]
  end
```

La figure cible reprend le diagramme et le texte L9–29 et L55–68. Les deux possibilités de stockage speed restent ouvertes. Les alertes ne sont pas matérialisées par le job actuel.

| Domaine | Référence / acquis | Écart et conséquence | Réutilisation et validation |
| --- | --- | --- | --- |
| Batch (CDC-06,16,25) | CSV réel, provenance, Delta overwrite. [Code](../ingestion/batch/load_opensky_history.py#L4-L23) | Six colonnes, aucune API batch distincte; historique géographiquement distinct. L'API dans le chemin batch est à préciser selon sources retenues. | Conserver ingestion, valider compte, types et provenance R02. |
| Speed (26–31,43–52) | Spark Structured Streaming lit Kafka brut, append et checkpoint. Flink consomme aussi brut et CDC, affiche décisions. [Spark](../ingestion/streaming/load_opensky_stream.py#L11-L38) · [Flink](../flink/src/main/java/SpeedAlerts.java#L18-L50) | Chaîne demandée passe par Flink avant stockage. Spark direct est utile comme conservation brute, mais aucun résultat Flink ne rejoint Delta. Event time, watermarks, dédup et agrégations 5/15/60 min absents. | Préserver Spark brut et comparateur Flink; arbitrer alternatives. R03–05, F03. |
| PostgreSQL/CDC (19–22,50,52) | WAL logique, DDL et REST dans guide, Broadcast State high_speed. [Compose](../compose.yaml#L68-L92) · [Guide](../Guide_reprise_AeroWatch.md#L204-L260) | Pas de zones via CDC; suppression ne retire pas seuil. Aucune persistance checkpoint Flink déclarée (amélioration). | Conserver POM, sources et DDL; vérifier format CDC, même JobID et suppression R05. |
| Météo/aéroports (17–18,64–65) | OpenSky seul. [Collecteur](../ingestion/streaming/collect_opensky.py#L10-L16) · [Silver](../lakehouse/build_opensky_silver.py#L30-L50) | METAR historique/live et OurAirports non intégrés. Définir correspondance spatiale et temporelle, âge météo et absence de match. | Réutiliser parsing, contrôles et stockage. F01. |
| Cohérence géographique/temporelle (23,27–28) | CSV du juillet 2019, latitudes 50–52 et longitudes 5–9 vérifiées; rectangle live Maroc 29–36, -13 à -1. [CSV](../data/samples/opensky_aviation_dataset.csv#L1-L3) · [Collecteur](../ingestion/streaming/collect_opensky.py#L10-L16) | Comparer les périodes ou zones sans préciser périmètre induit des biais. Vitesse/altitude/cap absents de l'historique, ML principalement streaming. Fenêtre de rapprochement à définir. | Préserver données disponibles, expliciter date, zone, couverture et clé; R02/R07/R09. |
| Bronze/Silver (53–65) | Deux Bronze, casts, quarantaine et Silver commune, GX neuf règles. [Batch Silver](../lakehouse/build_opensky_history_silver.py#L17-L59) · [Flux Silver](../lakehouse/build_opensky_stream_silver.py#L13-L66) · [Consolidation](../lakehouse/build_opensky_silver.py#L14-L92) · [GX](../lakehouse/validate_opensky_silver.py#L22-L60) | Approche valide en base, mais casse différente et offset sans partition, conflit arbitré en flux, GX après écriture et rejet incomplet des violations. Pas de contrôle exhaustif schéma/type ni enrichissement. | Garder données, projections et tests; R06–08, F04. |
| Gold/cube (66–79) | KPI horaires/zone, segments et scores. [Horaire](../lakehouse/build_opensky_gold.py#L18-L29) · [Zone](../lakehouse/build_opensky_gold_zones.py#L17-L39) | Vue SQL temporaire et grille ne constituent pas les dimensions/faits explicitement listés. Altitude distribution, densité, alertes manquantes. | Réutiliser KPI et mesures fiables, définir axes de cube, unités et relations. R09/F04. |
| ML/MLflow (80–91,101–102) | Segments 1–900 s, quatre features, standardisation, k 2/3/4, seed 42, séparation temporelle, distance centre et tracking fichier. [Segments](../lakehouse/build_opensky_trajectory_segments.py#L19-L62) · [Training](../lakehouse/train_opensky_kmeans.py#L17-L124) | Moyenne ≠ variabilité de vitesse; durée filtre sans feature; météo conditionnelle; stabilité multi-périodes, profils et anomalies synthétiques non réalisés. Sauvegarde modèle recommandée, pas exigée textuellement. | Conserver entraînement et scores; vérifier données exploitables et métriques R10, F05. |
| Airflow (92–100) | Neuf tâches, Silver à export. [DAG](../airflow/dags/aerowatch_pipeline.py#L19-L61) | Batch hors DAG; absence capteur; run ML bloque export. Écritures séparées et sources non figées. | Conserver DAG et image; valider rejeu R08, compléter orchestration F06. |
| BI (103–106) | Leaflet positions récentes directement collecteur et snapshot journalier. [Web](../web/dashboard.js#L26-L51) · [Live](../web/dashboard.js#L207-L265) | Leaflet montre appareils, positions, horaire et score. Ne couvre pas toutes mesures, pas de Power BI. L'équivalence Superset relève du professeur, la spécification projet nomme Power BI. | Préserver interface et JSON, arbitrer support de soutenance. R11/F07. |
| Supervision (107–114) | Prometheus collecteur et self, quatre panneaux. [Prometheus](../monitoring/prometheus.yml#L1-L11) · [JSON](../monitoring/aerowatch-grafana.json#L50-L351) | Pas de scrape Flink, lag, quota ni latence bout en bout. Fraîcheur publication ≠ latence. | Garder métriques et dashboard; valider R12, étendre F08. |
| Déploiement/sécurité (115–125,138–141) | Compose 11 services, accès locaux, données Delta et logs. [Compose](../compose.yaml#L1-L144) | Secret de développement dans Git, PLAINTEXT, RBAC/rétention/schémas versionnés absents; healthchecks, version exactes et ressources à améliorer. Docker/WSL2 non confirmés au pré-audit. | Conserver environnement, documenter catalogue/lignage et plan de recette. R00/R13/R14/F09. |

## Contrats Kafka

| Demandé L59 | Réel | Écart de raccordement |
| --- | --- | --- |
| aviation.opensky.raw | opensky.states.raw | Nom différent, producteurs et consommateurs déjà liés; décider si mapping acceptable ou migration contractuelle. |
| aviation.weather.raw | Aucun | Collecteur et contrat METAR nécessaires. |
| aviation.cdc.rules | aerowatch.public.alert_rules | Debezium produit un nom dérivé du préfixe/table. Décider mapping ou configuration de routage. |
| aviation.flights.enriched | Aucun | Sortie structurée Flink et consommation aval à concevoir. |
| aviation.alerts | Aucun | Comparateur existant émet chaînes dans stdout; définir clé, règle, seuil, vitesse et instant. |
| aviation.dlq | Aucun | Définir payload, motif, provenance et traitement des événements invalides. |
| Sans équivalent demandé | opensky.states.alert-test et topics internes Connect | Conserver isolation de test et topics techniques nécessaires. |

Sources : [collecteur](../ingestion/streaming/collect_opensky.py#L10-L22), [Spark](../ingestion/streaming/load_opensky_stream.py#L15-L20), [Flink](../flink/src/main/java/SpeedAlerts.java#L23-L50), [Connect](../compose.yaml#L77-L92), [DDL et topic](../Guide_reprise_AeroWatch.md#L228-L304). Les clés, formats, issue DLQ, politique d'événements tardifs et répartition des partitions doivent être approuvés avant adaptation. Un topic nommé correctement ne prouve pas un chemin actif.

## Gold demandé et équivalences partielles

| Objet demandé | Source de réutilisation | Écart |
| --- | --- | --- |
| dim_time | heure_utc, position_at | Dimension temporelle et clé. |
| dim_region | latitude_sud, longitude_ouest | Définition région/cellule et attributs. |
| dim_airport | futur référentiel OurAirports | Source et dimension absentes. |
| dim_aircraft | ICAO24 Silver | Dimension appareil unique et gouvernance des attributs. |
| fact_flight_observation | opensky_observations | Grain déjà proche; faits Gold et relations. |
| fact_air_traffic_hourly | opensky_hourly_kpis, opensky_hourly_zone_kpis | Grain heure/cellule et dimensions reliées. |
| fact_flight_anomalies | opensky_trajectory_scores | Grain segment, modèle/run, score et relations. |

[Silver](../lakehouse/build_opensky_silver.py#L30-L50) · [KPI](../lakehouse/build_opensky_gold.py#L18-L29) · [Zones](../lakehouse/build_opensky_gold_zones.py#L17-L39) · [Scores](../lakehouse/train_opensky_kmeans.py#L108-L124). Le nombre d'observations et le nombre distinct d'ICAO24 sont des mesures distinctes, et les distincts horaires ou par cellule ne sont pas additifs.

## Matrice de préservation

Catégories de traitement envisagé, sous réserve des résultats de la recette. « Conserver » signifie réutiliser le comportement existant quand il répond au besoin. Aucun fichier n'est modifié à cette étape.

| Module / artefact | Orientation | Justification et condition |
| --- | --- | --- |
| data/samples CSV | Conserver sans modification | Historique réel déjà présent, vérifier licence et représentativité. |
| ingestion/batch | Conserver et améliorer | Bronze et provenance utiles; compléter sources si périmètre requis. |
| Collecteur OpenSky | Conserver et améliorer | Publication et export live utiles; gestion quotas et erreurs à compléter. |
| Spark Structured Streaming | Conserver et intégrer | Périmètre brut solide à tester. Ajouter chemin des sorties Flink si option A; changement de rôle seulement si option B justifiée. |
| PostgreSQL/Connect | Conserver et compléter | DDL, CDC seuil fonctionnel dans code; zones, routage et init à préciser. |
| Flink Java/POM | Conserver et compléter | Broadcast State, sources, comparaison; sorties et event time manquent. JAR à reconstruire uniquement si nécessaire après vérifications. |
| Silver historique et flux | Conserver et améliorer | Typage et filtres; harmoniser identité, préserver provenance et enrichir. |
| Silver commune | Conserver et améliorer | Anti-jointure et priorisation; traiter conflits et offsets. |
| GX et test quarantaine/réconciliation | Conserver et compléter | Attentes et scénarios présents; couvrir schémas et types, vérifier rejets. |
| Gold KPI heure/zone | Conserver et intégrer | Base du cube, dimensions et faits à compléter. |
| Segments et K-means | Conserver et compléter | Pipeline exploitable; features et évaluation, stockage MLflow à tester. |
| Exports JSON | Conserver et intégrer | Contrat web existant; alimenter nouvelles mesures/support BI selon décision. |
| Airflow/Dockerfile | Conserver et compléter | Neuf tâches et dépendances; chargement batch et intégration à étudier. |
| Web Leaflet | Conserver et intégrer | Carte et suivi récents utiles; Power BI complémentaire si requis. |
| Prometheus/Grafana | Conserver et compléter | Quatre panneaux; métriques des composants manquants. |
| Compose | Conserver et améliorer | Base locale; init, volumes, mémoire, accès et reproductibilité à vérifier. |
| README, Guide, SPRINTS, docs | Conserver et compléter | Passation et historique de décisions; actualiser après preuves. |
| flink/target | Remplacer uniquement si justification technique | Artefacts binaires suivis, correspondance exacte non prouvée; privilégier sources et build reproductible après validation. |
| .gitignore | Conserver et améliorer si besoin | Exclusions Delta/checkpoints/MLflow; revoir artefacts de build après validation. |

## Décisions après recette

R00 et R13 déterminent la faisabilité locale. R03–05 et R08 déterminent les garanties du pipeline actuel. R09–12 établissent les restitutions et métriques réellement observables. Avec ces preuves, choisir le chemin Flink/Delta, le mapping Kafka, le périmètre météo/aéroports et géographique, le support BI autorisé, les contrats de qualité et la stratégie de stockage/monitoring. Un accès Trial éventuel devra être confirmé gratuitement avant tout engagement. Les alternatives sont détaillées dans [05A](05A_ALTERNATIVES_ARCHITECTURALES.md). Aucun choix définitif ni backlog de sprints à ce stade.

