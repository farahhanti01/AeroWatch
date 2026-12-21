# AeroWatch · 08 · Architecture cible validée

Décisions validées par l'utilisateur le 18 décembre 2026. Livraison dimanche 20 décembre 2026. Révision actuelle 3df57ab (Farah); développement à venir sur mohammed après autorisation. Référence des résultats [06](06_RAPPORT_TESTS.md) et exigences [04](04_MATRICE_CONFORMITE_CDC.md).

## 1. Décisions actées

- Alternatives A + D, Lambda locale sous Docker Compose, Spark Structured Streaming conservé pour Bronze brut, Flink enrichi avec sorties Kafka matérialisées en Delta par Spark.
- Microsoft Fabric exclu, aucun service payant.
- Interface opérationnelle Next.js, TypeScript, Tailwind CSS et Leaflet; interface décisionnelle Power BI Desktop, alimentée par exports Gold CSV (Parquet si utile mais CSV préférable pour la recette courte).
- Réutiliser les scripts, données, Docker Compose, checkpoints, DAG, modèles existants et l'interface Leaflet comme socle de référence.

Les détails de contrats et chemins ci-dessous sont les choix de conception proposés pour appliquer ces décisions, à valider avant les changements. Les fonctionnalités cibles restent à implémenter. Le diagramme montre le chemin demandé et les ajouts à réaliser, pas l'état testé.

## 2. Architecture de données cible

```mermaid
flowchart LR
  HIST["CSV historique / OurAirports"] --> BATCH["Spark batch existant"]
  BATCH --> BH[("Delta Bronze historique/référentiels")]
  OS["OpenSky REST"] --> COL["Collecteur Python existant"]
  MET["METAR · collecteur à ajouter"] --> KW["Kafka météo"]
  COL --> KR["Kafka brut OpenSky"]
  PG["PostgreSQL règles/zones"] --> CDC["Debezium"]
  CDC --> KC["Kafka CDC"]
  KR --> SS["Spark streaming brut existant"] --> BR[("Delta Bronze OpenSky")]
  KR --> FL["Flink · event time, dédup, règles"]
  KC --> FL
  KW --> FL
  FL --> KF["Kafka sorties enrichies / alertes / DLQ / fenêtres"]
  KF --> SD["Spark streaming sorties · nouveau checkpoint"]
  SD --> BFL[("Delta Bronze événements Flink")]
  KW --> MB[("Delta Bronze météo · matérialisation à prévoir")]
  BH --> SIL["Silver typage, qualité, réconciliation"]
  BR --> SIL
  MB --> SIL
  BFL --> SLA["Silver événements enrichis/alertes/rejets"]
  SIL --> G["Gold KPI, dimensions/faits, segments ML"]
  SLA --> G
  G --> ML["K-means / MLflow"]
  ML --> G
  SIL --> JSON["Exports JSON"]
  G --> JSON
  G --> CSV["Exports Gold CSV"]
  CSV --> BI["Power BI Desktop"]
  COL --> LIVE["positions.json"]
  LIVE --> NEXT["Next.js Leaflet · opérations"]
  JSON --> NEXT
  A["Airflow orchestration"] -.-> BATCH
  A -.-> SIL
  A -.-> G
  A -.-> ML
  COL --> P["Prometheus / Grafana"]
  FL --> P
```

La priorité livraison est le chemin OpenSky et CDC jusqu'aux sorties Kafka/Delta, les KPI et la restitution. METAR, OurAirports, dimensions complètes et instrumentation étendue sont des exigences explicites à réaliser selon capacité, avec statut restant dans le backlog si délai insuffisant.

## 3. Contrats Kafka et stockage

| Flux | Topic de travail | Contrat et destination |
| --- | --- | --- |
| OpenSky brut | opensky.states.raw (existant) | Payload time/state intact; Spark existant consomme. Nom CDC demandé aviation.opensky.raw : correspondance documentée à court terme, renommage éventuel après migration contrôlée des lecteurs, sans réinitialiser le checkpoint. |
| CDC règles | aerowatch.public.alert_rules (existant) | Enveloppe Debezium, op r/c/u/d, before/after, tombstone null. Correspondance au nom aviation.cdc.rules; conserver historique du topic pour test. |
| Météo | aviation.weather.raw | Événement METAR horodaté, station, provenance, données brutes; dépend du collecteur et de l'accès gratuit. |
| Enrichi | aviation.flights.enriched | Événement OpenSky avec clé observation, epoch position, coordonnées, vitesse/altitude/cap, identifiant de règle et statut d'évaluation, provenance. Météo/aéroport si jointure existante et documentée. |
| Alertes | aviation.alerts | event_id stable, clé observation, règle, seuil, valeur, event_time et version/snapshot règle. Seulement déclenchements réels, pas confondre décisions OK et alertes. |
| DLQ | aviation.dlq | Source/topic, partition/offset si disponible, motif, timestamp et payload ou référence contrôlée. Tombstone CDC valide doit invalider la règle selon op d sans devenir une erreur arbitraire. |
| Fenêtres | aviation.traffic.windows | Agrégats event-time 5/15/60 min, grain zone + fenêtre, compteur/définition de distincts, bornes UTC et politique des retards. |

Les deux topics existants restent utilisables immédiatement. La matrice liste les écarts de noms CDC-034/036; leur mapping doit être approuvé pour la soutenance et le renommage ne doit pas casser le checkpoint historique. Les topics nouveaux sont distincts du topic de test opensky.states.alert-test. Pour les fixtures injectées, utiliser un projet ou corpus de recette isolé et un indicateur is_test; exclure du tableau décisionnel normal.

## 4. Flink et reprise

Corriger en premier le défaut observé dans R05. Désérialisation Kafka null-safe (clé/valeur et métadonnées), validation structurelle JSON et branchement des opérations Debezium. Snapshot/insert/update alimentent le Broadcast State; delete retire la règle; tombstone ne fait pas crasher le job. Si règle absente, comportement explicite (événement enrichi rule unavailable et aucune alerte). Les payloads métier invalides sont dirigés vers la DLQ, les états valides vers sorties Kafka. Conserver comparaison de vitesse et Broadcast State de Farah.

Extraction event-time depuis position_time, watermarks bornés (tolérance initiale à confirmer avec fixtures), déduplication à identité (icao24, position_time) et state borné, fenêtres 5/15/60 min sur le grain défini. Checkpoint Flink dans un nouveau répertoire/volume dédié et stratégie de redémarrage; ne jamais réutiliser checkpoint Spark. Capturer le comportement quand un événement est tardif, sans masquer une perte. Tests sur événement 230 m/s aux seuils 220/250, delete/tombstone, nouveau seuil, restart et fixture de fenêtres. [R05](06B_PROBLEMES_ET_BLOCAGES.md).

## 5. Lakehouse et idempotence

- Bronze historique et OpenSky existants demeurent chemin brut. Les 89 lignes actuellement figées et leurs versions de table/checkpoint sont la référence de recette.
- Ajouter une requête Structured Streaming sur les topics de sorties Flink (un seul lecteur multi-topic si possible pour limiter RAM), table append `data/delta/bronze/flink_events` avec payload, topic, partition, offset, timestamp Kafka et ingestion. Nouveau checkpoint `checkpoints/flink_events`. Une table brute par chemin, et tables Silver typées distinctes par type d'événement. Les événements d'alerte sont intégrés aux KPI/faits sans compter à nouveau les observations brutes. Dédupliquer au niveau métier par event_id stable, conserver offsets comme provenance.
- Préserver `silver/opensky_observations` et ses règles GX; harmoniser ICAO24 et traiter les clés multi-partitions avec règle déterministe. Définir enrichissement météo/aéroport avec station/coordonnées, fenêtre temporelle, age et motif pour champ manquant; respecter périmètre historique juillet 2019 vs collectes décembre 2026.
- Garder `gold/opensky_hourly_kpis`, zones, segments et scores. Ajouter les faits d'alertes, dimensions et mesures manquantes selon périmètre. Les compteurs distincts doivent être calculés à leur grain et les vitesses nulles historiques exclues des moyennes. Gold est l'unique source des KPI décisionnels, sans somme erronée de distincts.
- Airflow orchestre les jobs batch/contrôles et exports; garder les 9 tâches prouvées, ajouter tâches ou dépendances uniquement avec tests. Spark streaming/Flink restent hors DAG comme services continus. Verrouiller versions d'entrées pour rejeu et isoler la dépendance de publication vis-à-vis de l'insuffisance ML après choix explicite.

## 6. Restitution et exploitation

### Interface opérations Next.js

Nouveau module web-next envisagé, serveur local léger. App Router, TypeScript, Tailwind, Leaflet via dépendance npm; composant carte client (pas de Leaflet SSR). Contrat JSON existant réutilisé via routes locales de lecture, répertoire data configuré, schema guards et gestion HTTP. Vue snapshot UTC et vue positions récentes explicites, polling 15 s, recherche/markers/tracks, KPI du snapshot avec date; état stale et mode replay visible. Ajouter les alertes à partir d'un export dédié quand leur persistance est validée. Pas de dépendance Fabric ni serveur de base supplémentaire. L'interface HTML actuelle sert de référence et solution de démonstration existante jusqu'à validation du portage.

### Power BI Desktop

Connecter des exports Gold **CSV UTF-8** à chemin stable dans data/delta/exports/bi, un fichier par table/grain. Dates UTC ISO, types numériques explicites (culture d'import à vérifier), nulls conservés, manifeste de génération avec versions Delta et périmètre. Power BI Desktop importe fichiers locaux et actualise via Actualiser. Pas de gateway, service cloud ou publication payante. MVP : KPI nombre positions et appareils distincts (grain clairement identifié), graphique par heure, vue zone, vitesse et couverture, alertes et scores si disponibles. Modèle de dimensions et relations si livré; sinon rapport explicite par agrégats.

Power BI Desktop est présent (2.159.1231.0); Node v26.13.1 et npm 11.20.0 aussi. [Preuve environnement](evidence/plan_environment.json). Aucun outil installé pendant recette.

### Exploitation

Groupes Compose séquencés : streaming Kafka/coll/Spark, CDC/Flink, jobs Lakehouse et interface. Machine 16 Go, moteur 7,377 Gio. Pic Airflow observé ~3,13 Gio, Spark stream ~1 Gio, groupe Kafka/Connect/Postgres/Flink ~2,5 Gio cumulé d'après instantanés. L'ajout du lecteur des sorties de Flink et des fenêtres nécessite une nouvelle mesure. La restitution MLflow/Grafana peut être arrêtée pendant un run lourd. Ne pas faire tourner tous les services inutilement. Préserver les métriques existantes, collecter métriques Flink (records, erreurs et lag/fraîcheur selon interface disponible) et l'état des collecteurs. Documenter politique d'accès local, secrets hors Git, rétention et catalogue. 

## 7. Porte de livraison

La cible est celle approuvée par l'utilisateur; les nouveaux éléments de contrats et de sécurité sont des choix proposés dans le périmètre. Valider d'abord la correction CDC sur l'historique contenant le tombstone, puis Kafka→Delta, sans régression R02/R04/R06/R07/R08/R09/R11/R12. Prouver une observation source et une alerte structurée tracées, une actualisation Power BI et l'interface opérationnelle. Les exigences restantes non réalisées avant dimanche seront explicitement listées avec preuve et impact. [Backlog](09_BACKLOG_LIVRAISON_DIMANCHE.md) · [Plan](10_PLAN_IMPLEMENTATION_ACCELERE.md).
