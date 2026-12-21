# Sprint 3.2B — Recette UI/UX

**PASS — 11/11 dashboards, 13/13 ressources API, 7/7 liens GX.**

Identité Editorial Aviation Intelligence : palette crème, vert profond et cuivre, titres Georgia, chiffres Segoe UI, surfaces claires, styles partagés. Cartographie locale claire, radar rétractable, pas de replay, comparaison vitesse/seuil, boussole METAR, drill-down OLAP sur cellules non vides, filtre PCA par cluster, catalogue et graphe de pipeline réutilisés. Data Docs natifs et outils qualité préservés.

- TypeScript, lint et build de production : PASS.
- Edge desktop (1600 × 1000) et largeur mobile 390 px : PASS pour les 11 pages.
- Navigation mobile/desktop et tooltip : PASS.
- Contraste des 12 paires principales vérifiées : minimum 5,01:1, PASS.
- API : 13 HTTP 200 ; aucun échec des requêtes API ni erreur JavaScript durant la recette.
- Gold en Snapshot : 267 368 observations (267 280 historiques + 88 streaming), 2 349 appareils, 21 alertes, 5 299 METAR, 86 581 aéroports.
- Great Expectations : six rapports, 36 contrôles réussis, 19 rejets METAR. Sept liens HTTP 200.
- Limites : Docker arrêté, télémétrie live indisponible ; données Snapshot/Replay visibles. Mode sombre reporté.

## Captures et résultat par page

- 01_command — PASS — [capture](evidence/01_command.png)
- 02_radar — PASS — [capture](evidence/02_radar.png)
- 03_replay — PASS — [capture](evidence/03_replay.png)
- 04_aircraft — PASS — [capture](evidence/04_aircraft.png)
- 05_alerts — PASS — [capture](evidence/05_alerts.png)
- 06_weather — PASS — [capture](evidence/06_weather.png)
- 07_analytics — PASS — [capture](evidence/07_analytics.png)
- 08_ai — PASS — [capture](evidence/08_ai.png)
- 09_lakehouse — PASS — [capture](evidence/09_lakehouse.png)
- 10_governance — PASS — [capture](evidence/10_governance.png)
- 11_pipeline — PASS — [capture](evidence/11_pipeline.png)

Preuves : [recette Edge](evidence/browser_editorial.json), [API](evidence/api_editorial.json), [navigation](evidence/navigation_editorial.json), [contrastes](evidence/contrast.json), [planche visuelle](evidence/visual_contact_sheet.jpg).
