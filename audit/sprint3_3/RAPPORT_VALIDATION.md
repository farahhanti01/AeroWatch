# Sprint 3.3 — Navigation contextuelle

**Verdict PASS.** Branche mohammed, Snapshot, 20 décembre 2026.

## Fonctionnalités livrées

- Paramètres d'URL partageables : ICAO24, date UTC, source, région, observation_id, segment_id (clé composite des exports existants), bornes segment, station et heure METAR, dataset, table et service. Sélections et filtres pertinents restaurés au rechargement, navigation retour et réinitialisation.
- Command Center/Radar → alerte, appareil, Replay, METAR exact, Analytics et AI selon disponibilité. Replay retrouve la première date réellement disponible lorsqu'aucune date n'est imposée ; sélection exacte de l'observation ou instant lorsqu'il existe. Segments ML rejoués dans leurs bornes observées. Pas d'interpolation des lacunes.
- Weather montre le rapport METAR associé à l'observation, distinct de la dernière station. Analytics transmet le périmètre source/date/région au Radar, et les positions sont filtrées avant la sélection des derniers états. Le scénario réel flux 2026-12-17, région 33:-8, correspond à 6 positions et 4 appareils distincts dans le cube et 4 marqueurs Radar.
- Lakehouse ↔ Data Quality et Pipeline Observatory ; lien dataset GX vers table Silver, service sélectionné partageable.
- États explicites sans trajectoire, météo ou score ; actions dépendantes des données masquées ou désactivées. Identité Editorial Aviation Intelligence conservée.

## Fichiers

- `web-next/lib/navigation.ts` : contrat de contexte partagé, URL et paramètres.
- `web-next/components/operations.tsx` : liens, filtres, sélections, navigation et états d'absence.
- `web-next/app/globals.css` : styles des actions et du contexte avec les tokens existants.
- `web-next/scripts/test-navigation-context.mjs`, `test-sprint33-regression.mjs` : recette reproductible.

## Tests

| Contrôle | Résultat |
|---|---|
| TypeScript, lint, build de production | PASS |
| Parcours contextuels Edge | 7/7 PASS |
| Non-régression des dashboards | 11/11 PASS |
| API existantes | 13/13 HTTP 200 |
| Liens GX depuis Quality | 7/7 HTTP 200 |
| Responsive 390 px, navigation mobile/desktop, tooltip | PASS |
| Erreurs navigateur et API en échec | 0 |

Preuves : [parcours contextuels](evidence/context_tests.json), [régression](evidence/browser_regression.json), [API](evidence/api_regression.json), [navigation](evidence/navigation_regression.json).

Captures : [alerte](evidence/alert_context.png), [Replay](evidence/replay_context.png), [Radar filtré](evidence/radar_scope.png), [METAR](evidence/weather_context.png), [OLAP](evidence/analytics_context.png), [segment streaming](evidence/segment_context.png), [segment historique](evidence/historical_context.png), [absence de données](evidence/unavailable_context.png), [Quality](evidence/quality_context.png), [Pipeline](evidence/pipeline_context.png), [mobile](evidence/mobile_context.png). Les onze captures des dashboards sont également conservées.

## Limites

Snapshot radar limité aux 88 observations streaming exportées ; l'historique reste consultable dans Replay. La région du cube est un filtre Radar lorsque les observations sont disponibles ; l'action Replay du jour conserve le jour et la source. Scores historiques individuels limités à l'export des 25 plus atypiques et au résumé par appareil. Le segment_id est une clé composite des exports, pas un feature_id ML natif. Live indisponible, Docker arrêté. Aucune nouvelle intégration analytique, modification des pipelines, entraînement, installation, commit, push ou merge.

**Visualisation** : http://127.0.0.1:3001/ ; [Radar contextualisé](http://127.0.0.1:3001/live) ; [OLAP](http://127.0.0.1:3001/analytics?source=flux&date=2026-12-17&region=33%3A-8&mask=0) ; [qualité METAR](http://127.0.0.1:3001/governance?dataset=metar).
