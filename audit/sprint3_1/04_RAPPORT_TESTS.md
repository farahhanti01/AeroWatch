# Rapport de tests Sprint 3.1 — 20 décembre 2026
Verdict global web : PASS pour les onze dashboards prioritaires. Les tests portent sur les données existantes et sur le mode services indisponibles.
| Scénario | Résultat | Preuve |
|---|---|---|
| Aviation Command Center, 7 KPI et 33 marqueurs | PASS | 01_command.png |
| Radar, recherche, couches, densité, Live périmé, plein écran | PASS | 02_radar.png |
| Replay, lecture/pause, timeline, export GeoJSON | PASS | 03_replay.png et replay.geojson |
| Aircraft Intelligence, profil et météo contextuelle | PASS | 04_aircraft.png |
| Alerts, sélection événement et timeline CDC | PASS | 05_alerts.png |
| Weather, région, station GMMN, METAR brut, recherche paginée | PASS | 06_weather.png |
| Analytics, masque, distinct non additif et drill-down | PASS | 07_analytics.png |
| AI, deux PCA réelles, profils et distributions | PASS | 08_ai.png |
| Lakehouse, 36 tables, filtre couche et lineage | PASS | 09_lakehouse.png |
| Governance, scorecards et filtre échecs | PASS | 10_governance.png |
| Observatory, sondes et archives vérifiées | PASS | 11_pipeline.png |
| Responsive 390×844, 11 pages | PASS | 11 captures *_mobile.png |
| Navigation desktop/mobile et tooltip graphique | PASS | navigation_v2.json |
| 13 ressources API, HTTP 200 | PASS | api_v2.json |
| Erreurs console et requêtes HTTP invalides | PASS | browser_v2.json : zéro |
| TypeScript, ESLint, build production | PASS | npm.cmd run typecheck, lint, build (0 erreur et 0 avertissement) |
| Gold et catalogue conformes aux preuves Sprint 3, PCA/histogrammes | PASS | data_validation.json |
| Scan secrets client et sources | PASS | 28 fichiers, 0 résultat |
| Live réellement récent / télémétrie active | BLOCKED | Docker arrêté, snapshot daté du 17/12/2026; comportement indisponible testé. Aucune donnée simulée. |
| 3D, Copilot | REPORTÉ | Hors fonctionnalités essentielles |
```
13 API HTTP 200, 11/11 scénarios desktop/mobile, 0 erreur console.
```
Première tentative météo : sélecteur de test exact non reconnu, et deux appels initiaux d'ICAO24 vide (400). Les corrections d'accessibilité, attente requête valide et icône ont été vérifiées par la recette finale. Le test navigation initial vérifiait trop tôt l'ancienne page; attente de changement de route ajoutée. Ensuite trois erreurs de désinitialisation Leaflet ont été détectées lors de la navigation réelle; animations désactivées pour les changements de vue et nettoyage sûr de la carte, puis test de navigation PASS sans erreur JavaScript.
## Ressources
20/12 15:36 UTC : Windows 15,23 Gio visibles, 3,40 Gio libres; deux processus Node total ~158 Mio (165445632 octets). Docker pipe absent (Docker non démarré). Aucun traitement ML/Spark relancé.
## Intégrité
267368 observations Gold (267280 historique + 88 flux), 2349 appareils distincts, 21 alertes, 5299 rapports METAR, 58 positions météo compatibles, 267323 positions associées à une référence aéroport proche. Catalogue 36 tables. PCA : 7 et 49268 lignes, histogrammes et clusters totalisent exactement leurs volumes. 1174 points historiques affichés et 7 streaming; aucune modification des scores ou entraînements.

