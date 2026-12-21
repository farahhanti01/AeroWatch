# Sprint 3.6 — AI Lab & Explainable AI

**Verdict PASS · 21 décembre 2026 · branche mohammed · Snapshot**

## Fonctionnalités réalisées

- Model Performance Center : partitions temporelles, paramètres MLlib, silhouettes et configurations K réellement évaluées, effectifs, distributions, métriques historiques et liens vers les deux runs MLflow. KPI 144 126 corrigé et vérifié sur desktop et mobile.
- Cluster Explorer : PCA descriptive archivée, zoom, filtres ICAO24/score, sélection de clusters et points, histogrammes et comparaison des profils moyens. Les 1 174 points historiques et 7 streaming ont tous été reliés à leur segment Gold exact.
- Investigation : pagination de tous les scores, filtre modèle/cluster/ICAO24/date/score, classement, export CSV de la page, carte des positions de fin, détail et liens Radar/Replay/Aircraft. Les bornes historiques utilisent window_start et position_time réels. Les alertes associées sont jointes uniquement par observation_id effectivement présente dans l'intervalle.
- Explainable AI : lecture des VectorAssembler, StandardScaler et KMeans archivés (ordre des variables, mean/std, centroïdes et métrique euclidienne). Tableau brut/standardisé/centroïde/écart/écart²/pourcentage, barres horizontales et texte déterministe. Distance = racine de la somme des écarts² ; contribution = écart² divisé par cette somme.
- What-if : vecteur modifiable séparé du segment réel, centre le plus proche, distance et contributions recalculés. Les essais restent en mémoire et ne modifient aucune table.

## Résultats réels

| Contrôle | Historique | Streaming |
|---|---:|---:|
| Scores existants réconciliés | 49 268 / 49 268 | 7 / 7 |
| Affectations divergentes | 0 | 0 |
| Erreur max NumPy sur tous les scores | 1,776e-15 | 2,220e-16 |
| Exemple score maximal Gold | 20,044832506309213 | 2,067157814496785 |
| Alertes effectivement associées à cet exemple | 0 | 2 |
| Simulation au centroïde d'un autre cluster | Cluster 0, distance 2,424e-16 | Cluster 1, distance 2,989e-16 |

Tolérance de réconciliation 10⁻⁹. Modèles : historique run 25c948cd18ab421f919ceb2719a7e8e8 (Gold v1), streaming 8e15b36b4733487e94785606b7aa7d69 (Gold v6). Versions Delta revérifiées après tests. Aucun entraînement, aucune ingestion ou donnée Gold modifiée.

## Tests

| Contrôle | Statut |
|---|---|
| Tests indépendants NumPy / artefacts Spark | 11/11 PASS |
| Scénarios Edge ML : modèle/KPI, PCA/zoom, filtres/CSV, navigation, simulation, absence de données | 6/6 PASS |
| Non-régression des 11 dashboards | 11/11 PASS |
| Ressources API existantes / liens GX | 13/13 et 7/7 HTTP 200 |
| TypeScript, lint, build | PASS |
| Responsive, navigation contextuelle | PASS |

Le premier essai de filtre a rencontré une limite de concurrence HTTP 429 lors du remontage du composant. La correction préserve l'état et limite les nouvelles tentatives serveur. Le scénario a été retesté avec succès.

Preuves : [calculs indépendants](evidence/ml_independent.json), [Edge](evidence/browser_ml.json), [régression](evidence/browser_regression.json), [API](evidence/api_regression.json), [CSV](evidence/filtered_segments.csv).

Captures : [Performance et clusters](evidence/models_and_clusters.png), [PCA sélection](evidence/pca_selection.png), [Investigation](evidence/investigation.png), [Explication historique](evidence/historical_explain.png), [Explication streaming](evidence/stream_explain.png), [Simulation](evidence/what_if_simulation.png), [Mobile](evidence/ai_mobile.png).

## Fichiers et limites

`web-next/scripts/ml_explain.py`, `app/api/ml/route.ts`, `components/ai-lab.tsx`, `components/operations.tsx`, `lib/navigation.ts`, `scripts/geospatial_engine.py`, `app/globals.css` et scripts de recette. Aucun modèle, artefact MLflow ou Gold modifié.

- Streaming : 7 segments évalués dans un seul cluster, silhouette test indisponible ; aucune conclusion de sûreté aérienne.
- PCA échantillonnée et descriptive, distincte de l'espace standardisé d'entraînement. Export CSV limité à la page filtrée de 20 segments. Simulations numériques sans garantie de cohérence physique.
- MLflow GUI indisponible en Snapshot Docker arrêté ; métriques et liens réels conservés. Aucun commit/push/merge. Attente de validation avant Sprint 3.7.
