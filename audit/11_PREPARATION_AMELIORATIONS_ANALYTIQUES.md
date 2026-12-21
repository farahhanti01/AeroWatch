# AeroWatch — Préparation des améliorations analytiques

**20 décembre 2026 · Branche mohammed · Mode Snapshot**

Audit ciblé des API, composants, métadonnées Delta/Parquet et artefacts ML. Les six évolutions sont faisables localement. Préserver l'identité Editorial Aviation Intelligence et les onze dashboards.

## 1. Socle réellement disponible

| Ressource inspectée | État |
|---|---|
| Gold observation v4 | 267 368 positions, 2 349 appareils, 32 dates indexées ; latitude, longitude, UTC, source, région, aéroport, météo, décision et seuil Flink |
| Gold dimensions v4 | 667 heures, 32 régions, 86 581 aéroports, 2 349 appareils |
| Gold analytique | CUBE v4 : 675 cellules ; ROLLUP v3 : 702 ; GROUPING SETS v3 : 850 ; faits horaires : 667 lignes |
| Anomalies et fenêtres Gold v4 | 28 anomalies (21 Flink et 7 scores ML streaming), 74 fenêtres Flink |
| Snapshot web | 88 positions streaming ; alertes Flink : 21 ; tracks individuels indexés ; 5 299 METAR Silver |
| ML | 7 scores streaming (v6), 49 268 scores historiques (v1), PCA et profils, artefacts des deux pipelines entraînés |
| Catalogue | 36 tables : version, volume, granularité, clés, dictionnaire, lineage et qualité |
| Stockage analytique local | 13 fichiers Parquet BI existants dans `data/delta/exports/bi/powerbi_parquet/`, CSV correspondants ; manifestes de versions |

API GET sur exports autorisés, pagination limitée à 250, recherche textuelle. Les 13 ressources validées sont couvertes ; d'autres routes existent.

## 2. Faisabilité par fonctionnalité

### 1 — Cartographie avancée

**Disponible.** `positions`, `livePositions`, `track?icao24=&date=`, `dates`, `aircraft`, `airports`, `weatherStations`. Leaflet, fond géographique local Natural Earth, sélection, couches, densité par maille 1°, trajectoires interrompues après 15 minutes, export GeoJSON.

**Manquant.** Requête spatiale par emprise/zoom/période, densité historique multi-appareils, agrégation hexagonale et chargement progressif. Le JSON `positions` couvre seulement 88 positions streaming et son schéma actuel omet plusieurs enrichissements présents dans Gold (station, vitesse/seuil Flink associés, aéroport). Les tracks exposent un sous-ensemble des colonnes Gold. Les stations METAR sont limitées à 500 par réponse ; le référentiel d'aéroports web est réduit aux correspondances exportées.

**Approche.** Étendre les sélections serveur au fait Gold et préserver Leaflet pendant une expérimentation MapLibre/deck.gl isolée. Fond vectoriel local compatible Snapshot, couches positions/trajectoires/hexagones, filtrage spatial et temporel avant rendu. Densité = nombre de positions observées par cellule, distinct des appareils uniques. Aucune interpolation entre positions absentes.

**Fichiers :** `components/traffic-map.tsx`, `components/operations.tsx` (Traffic/Replay), route API, `scripts/index_data.py`, `public/world.geojson`. **Dépendances :** MapLibre/deck.gl à évaluer ; WebGL et fond local à tester. **Difficulté haute · P2.**

### 2 — Self-Service Analytics

**Disponible.** `cube`, `rollup`, `grouping`, `overview`, tables Gold et Parquet dimensionnels. Recharts, filtres par masque, source, région, date et heatmap avec drill-down.

**Manquant.** Sélection libre de dimensions et mesures, agrégation serveur, séries sur plusieurs granularités, tri/export et filtres combinés. Le JSON du cube omet les sommes et moyennes de vitesse présentes dans le Delta/Parquet. Le fichier `web_index/hourly.json` existe mais n'est pas exposé par la liste des ressources.

**Approche.** Construire un catalogue de mesures autorisées et une API analytique paramétrée en lecture seule. Réutiliser les agrégats pour les requêtes compatibles et le fait observation pour les combinaisons nouvelles. Compter les distincts au grain demandé, calculer la vitesse pondérée avec somme/effectif et exclure les valeurs nulles. Ne jamais additionner plusieurs grouping_mask ; fenêtres Flink 5/15/60 min à analyser séparément. Respecter les périodes réellement couvertes (historique et streaming discontinus).

**Fichiers :** `operations.tsx` (Analytics, Chart, Table), `lib/data.ts`, route API, Parquet BI. **Dépendances :** Recharts existant ; DuckDB local proposé pour requêtes flexibles. **Difficulté moyenne · P0.**

### 3 — AI Lab

**Disponible.** `pcaStream`, `pcaHistory`, `streamScores`, `historicalScores`, `aircraftScores`, `streamML`, `historicalML`. PCA filtrable par cluster, profils moyens et histogrammes. Le PCA historique présente 1 174 points échantillonnés sur 49 268 scores ; le streaming présente 7 points du groupe observé.

**Manquant.** Identifiant précis dans les points PCA (actuellement ICAO24, cluster, score, PC1/PC2), accès paginé aux scores historiques au-delà des 25 plus atypiques, lien vers le segment et explication individuelle.

**Approche.** Exporter une clé `feature_id` historique ou ICAO24 + début/fin streaming ; récupérer les caractéristiques et les positions observées de l'intervalle. Les Parquet `std/mean` du StandardScaler et `clusterIdx/clusterCenter` du K-means existent pour les runs validés (stream `8e15b36…`, historique `25c948cd…`). Lire ces artefacts avec PyArrow ; expliquer la distance par les contributions quadratiques (feature standardisée − centroïde)², puis vérifier la racine de leur somme contre le score enregistré. La PCA descriptive utilise sa propre standardisation ; ses coordonnées ne représentent pas directement la distance du modèle. Aucun réentraînement, aucun diagnostic aérien.

**Fichiers :** `operations.tsx` (PCA/AI), `scripts/export_v2.py`, `scripts/export_delta.py`, route API, `data/raw/sprint2/models/`, `data/raw/sprint25/models/`. **Dépendances :** PyArrow/NumPy existants. **Difficulté moyenne · P0.**

### 4 — AI Copilot (Text-to-SQL)

**Disponible.** Parquet Gold versionnés, dictionnaire et granularités du catalogue ; environnement Python. Exécutable Ollama détecté. Aucun modèle dans le répertoire de manifestes Ollama par défaut n'a été constaté ; disponibilité du service, du modèle et performances non testées. DuckDB absent des environnements Python système, data et GX inspectés.

**Manquant.** Moteur de requête, modèle local utilisable, contrat d'inférence, validation SQL et garde-fous.

**Approche.** Commencer par le moteur analytique déterministe de la fonctionnalité 2. Prototype Copilot avec modèle local compact si disponible, limité à la génération de demandes analytiques structurées ou SQL validé. Utiliser exclusivement les vues Gold approuvées, requêtes SELECT uniques contrôlées par analyse syntaxique, projections et agrégations autorisées ; interdire DDL/DML, extensions, lecture arbitraire de fichiers, accès réseau et secrets. Exécution dans processus isolé, accès externe désactivé après chargement des relations approuvées, mémoire/temps/lignes plafonnés. Afficher SQL, sources/versions, résultat et limite de couverture. Si le modèle local est indisponible, l'interface de requêtes prédéfinies reste utilisable.

**Fichiers :** nouvelles route serveur Copilot, module analytique isolé et panneau Next.js ; catalogue et Parquet existants. **Dépendances :** DuckDB, validateur SQL, Ollama + modèle local à confirmer ; RAM 16 Go. **Difficulté haute · P3 expérimental.**

### 5 — Navigation contextuelle

**Disponible.** Radar → Aircraft via `/aircraft?icao24=` ; Replay lit déjà ce paramètre au chargement. Les alertes ont `observation_id` et le fait anomalie Gold expose ICAO24/time_id ; les scores possèdent ICAO24 et des timestamps dans les tables Gold.

**Manquant.** Contexte date/intervalle/observation/feature_id propagé dans les liens ; Replay choisit actuellement le premier jour indexé, même si l'appareil demandé y est absent. Les cartes PCA ne permettent pas d'ouvrir le segment exact.

**Approche.** Contrat partagé d'URL (ICAO24, date UTC, timestamp, identifiant observation/segment), synchronisation des sélections et résolution des dates disponibles. Ajouter liens vers Radar, Replay, Aircraft, Alerts et AI avec retour contextuel. Une absence de correspondance reste explicite.

**Fichiers :** `operations.tsx`, `traffic-map.tsx`, routes track/aircraftScores. **Dépendances :** Next.js et Leaflet existants. **Difficulté faible · P0.**

### 6 — Prévisualisation et lineage

**Disponible.** `catalog` contient 36 entrées détaillées et leurs relations de provenance déclarées ; navigation Bronze/Silver/Gold/Quarantine et lineage local existants. `gxQuality` relie les preuves qualité.

**Manquant.** Aperçu paginé au niveau table, navigation amont/aval et filtrage de colonnes. Les liens du catalogue représentent une provenance déclarée, sans preuve de lineage d'exécution exhaustive.

**Approche.** Endpoint de prévisualisation avec identifiant de table issu du catalogue autorisé, projection de colonnes selon classification, limite 100 lignes, indication de version Delta et date. Lecture via Delta/PyArrow existants pour les tables non couvertes par les exports ; priorité Gold. Rendre les nœuds de lineage cliquables et calculer les liens inverses ; relier GX quand disponible. Éviter les payloads CDC bruts confidentiels et les secrets.

**Fichiers :** `operations.tsx` (Governance), route API, `lib/data.ts`, `lakehouse/export_metadata_catalog.py` (référence), catalog.json. **Dépendances :** Delta-rs/PyArrow, composants actuels. **Difficulté moyenne · P1.**

## 3. Backlog priorisé

Estimations de développement et recette locale, à confirmer après autorisation. P0 = essentiel, P1 = important, P2 = amélioration, P3 = exploration.

| Priorité | Tâche | Dépendances | Durée | Critère d'acceptation |
|---|---|---|---|---|
| P0 | Navigation contextuelle | Contrats API existants | 2–3 h | Alerte/score ouvre le bon appareil et intervalle ; retour fonctionnel |
| P0 | Moteur Self-Service + graphiques | Parquet, dictionnaire ; DuckDB à autoriser | 5–7 h | Agrégats indépendants identiques à Gold, distincts corrects, filtres et export |
| P0 | Investigation ML + contributions | Navigation ; artefacts ML | 4–6 h | Segment réel sélectionnable et score reconstitué à tolérance numérique documentée |
| P1 | Aperçu tables + lineage | Catalogue, lecteur local | 3–4 h | Aperçu versionné paginé et liens amont/aval ; données sensibles exclues |
| P2 | Carte avancée (prototype puis intégration) | Navigation, requête spatiale ; WebGL | 5–8 h | Couches/hexagones réelles, zoom fluide, trajectoires avec lacunes, Snapshot hors réseau |
| P3 | Copilot local | Moteur analytique validé, modèle local, contrôles SQL | 6–10 h | Questions de référence réconciliées avec Gold ; requêtes non autorisées rejetées |

Ordre proposé : navigation → Self-Service → AI Lab → catalogue → cartographie avancée → Copilot. Recette de chaque lot dans Edge, contrôle TypeScript/lint/build, vérification des 13 ressources API et des liens GX. Durée totale estimée : 25–38 h, selon le prototype Copilot.

**État :** audit seul, aucun programme applicatif modifié, aucune installation ou relance des pipelines, aucune modification Git. Attente de validation avant développement.
