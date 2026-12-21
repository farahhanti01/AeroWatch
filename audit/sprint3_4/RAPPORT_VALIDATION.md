# Sprint 3.4 — Self-Service Big Data Analytics

**Verdict PASS · branche mohammed · mode Snapshot · 20 décembre 2026**

## Fonctionnalités

- Quatre onglets intégrés au dashboard existant : Analytics Studio, OLAP Explorer (CUBE/ROLLUP/GROUPING SETS et navigation Sprint 3.3 préservés), Advanced Analytics (14 analyses prédéfinies), Saved Analyses (stockage navigateur).
- Constructeur dynamique pour cinq datasets Gold, jusqu'à trois dimensions et six mesures, agrégations compatibles, période UTC, source, région, ICAO24, aéroport et filtres spécifiques, tri/Top N. Boutons Run Analysis, Reset Filters, View SQL réellement exécuté, Export CSV, Save Analysis et Explore Details.
- KPI, barres verticales/horizontales/empilées, lignes avec lacunes, histogrammes, heatmaps et pivot, scatter et box plots à quartiles min/P25/P50/P75/max. Table paginée ; sélection de cellules/lignes et drill-down.
- Analyses de trafic, ranking heures/régions, moyennes mobiles et LAG par source, périodes disjointes de même durée avec jours observés, distributions, couverture et percentiles, alertes Flink et distances au centroïde.
- Interface Editorial Aviation Intelligence conservée. Aucun changement de pipeline, modèle, table Delta ou Power BI.

## Architecture et sécurité

Spark SQL reste le moteur de préparation Big Data/Gold. DuckDB 1.4.3 est installé uniquement dans `web-next/.data-venv`, version déclarée dans requirements-analytics.txt. PyArrow lit les exports Parquet BI autorisés avec contrôle des volumes et colonnes par rapport au manifeste ; les scores ML sont lus au numéro de version Delta catalogué via Delta-rs. Les deux méthodes évitent la lecture des anciens fichiers physiques d'une table Delta.

Nouvelle API GET/POST /api/analytics ; contrat JSON de dimensions, mesures, filtres, agrégations et tri. Le processus Python construit exclusivement des requêtes SELECT à partir de listes blanches ; valeurs liées par paramètres, aucune chaîne SQL libre, accès fichiers/réseau externes DuckDB désactivés, données Arrow enregistrées sous noms fixes. Limites : 500 groupes retournés, pagination de 12 côté interface, deux analyses simultanées, 25 s par processus, 512 Mo mémoire DuckDB et 2 threads. Le moteur, versions, durée SQL, préparation, réponse et nombre de groupes sont affichés. Le futur Copilot pourra réutiliser ce contrat structuré.

## Résultats indépendants

| Test | Résultat réel |
|---|---|
| Observations consolidées | 267 368 |
| Appareils distincts globaux | 2 349 |
| Historique / streaming | 267 280 / 88 observations |
| Appareils distincts par source | 2 317 / 33 (non additifs) |
| Vitesse/altitude historique mesurée | Aucune valeur ; agrégats NULL, effectif 0 |
| Vitesse streaming P50/P95/P99 | 229,255 / 278,0605 / 291,8206 m/s, n=88 |
| Couverture météo du flux | 58/88 = 65,91 % |
| Couverture aéroport du flux | 43/88 = 48,86 % |
| Comparaison historique 1–7 / 8–14 juillet 2019 | 66 540 / 60 620 observations, 7 jours observés de chaque côté |
| Région historique la plus observée | 50:8, 59 650 observations |
| Alertes Flink | 21 |
| Fenêtres 5 min | 55 sur 74 fenêtres toutes durées |
| Scores historiques / streaming | 49 268 / 7 évaluations, distributions réconciliées |

Calcul indépendant via feuilles de données Arrow et NumPy, sans DuckDB pour les valeurs de référence ; 24 scénarios PASS, comprenant compte distinct global, filtres, fenêtre mobile/LAG, percentile, couvertures, absence de mesures, ranking, chiffres de périodes, quartiles et injection/requêtes non autorisées. Les résultats et requêtes détaillés sont dans [independent_analytics.json](evidence/independent_analytics.json).

## Temps réellement mesurés

16 réponses analytiques HTTP 200 observées lors de la recette Edge finale : SQL min/médiane/max 9.7/115.7/313.5 ms ; réponse backend complète 706/924.5/1341 ms. Mesures sur l'instantané local actuel, sans test de charge. La préparation et le lancement du processus expliquent une partie importante de la latence.

## Recette

| Contrôle | Verdict |
|---|---|
| Calculs et garde-fous indépendants | 24/24 PASS |
| Scénarios Edge Analytics | 10/10 PASS |
| TypeScript, lint (0 warning), build production | PASS |
| Onze dashboards (responsive 390 px inclus) | 11/11 PASS |
| 13 API existantes et sept liens GX | 13/13 et 7/7 HTTP 200 |
| Navigation et tooltip | PASS |
| Erreurs JavaScript / requêtes de régression en échec | 0 |

Les échecs intermédiaires concernaient les assertions navigateur (série streaming à un seul point, casse du titre de tableau, libellé de filtre partagé). Les assertions ont été corrigées et les scénarios retestés avec succès. Preuves finales : [browser_analytics.json](evidence/browser_analytics.json), [browser_regression.json](evidence/browser_regression.json), [api_regression.json](evidence/api_regression.json), [navigation_regression.json](evidence/navigation_regression.json), [CSV exporté](evidence/analysis.csv).

## Fichiers concernés

- `web-next/scripts/analytics_engine.py`, `requirements-analytics.txt`, `test-analytics-independent.py` : moteur, dépendance et vérification.
- `web-next/app/api/analytics/route.ts` : processus isolé, validation de requête et réponse.
- `web-next/components/analytics-studio.tsx`, `operations.tsx`, `app/globals.css` : interface et intégration OLAP.
- `web-next/scripts/test-analytics-browser.mjs`, `test-sprint34-regression.mjs` : recette navigateur.

## Captures et visualisation

[Constructeur et SQL](evidence/studio_query.png) · [Timeline](evidence/traffic_timeseries.png) · [Moyenne mobile](evidence/rolling.png) · [Barres empilées](evidence/traffic_stacked.png) · [Couverture](evidence/coverage.png) · [Histogramme](evidence/speed_histogram.png) · [Heatmap](evidence/heatmap.png) · [Pivot](evidence/pivot.png) · [Box plot](evidence/cluster_boxplot.png) · [Scatter](evidence/scatter.png) · [Comparaison](evidence/period_comparison.png) · [Sauvegarde](evidence/saved_analyses.png) · [OLAP](evidence/olap_explorer.png) · [Mobile](evidence/analytics_mobile.png).

URL : http://127.0.0.1:3001/analytics ; exemples exécutés automatiquement : [trafic](http://127.0.0.1:3001/analytics?tab=studio&preset=0), [couverture](http://127.0.0.1:3001/analytics?tab=studio&preset=8), [clusters](http://127.0.0.1:3001/analytics?tab=studio&preset=10).

## Limites documentées

- Cinq datasets analytiques et les trois agrégats Spark existants ; les autres Gold restent accessibles via les interfaces déjà présentes.
- Top N et matrice sur groupes retournés, sans extrapolation aux groupes tronqués. Les comptes distincts ne sont ni empilés ni additionnés. Les dates absentes restent des lacunes ; les moyennes mobiles utilisent les jours observés, pas un calendrier continu.
- Les filtres textuels hors source/fenêtre nécessitent une valeur exacte. Les analyses sauvegardées sont propres au navigateur. Les exports sont vérifiés par schéma/volume et manifeste, sans signature cryptographique. Le plafond mémoire DuckDB ne couvre pas l'allocation Arrow ; la volumétrie actuelle a été validée mais le dimensionnement de production reste à évaluer.
- Docker arrêté ; le mode Snapshot n'a pas de télémétrie live. Aucun commit/push/merge. Sprint 3.5 en attente de validation.
