# Sprint 3.5 — Advanced Geospatial Intelligence

**Verdict PASS · 21 décembre 2026 · branche mohammed · mode Snapshot**

## Réalisation

- Composant Leaflet partagé par Command Center, Radar, Replay, Aircraft, Weather, Alerts, Analytics et AI Lab. Fonds locaux Natural Earth 1:110m et 1:50m (242 entités, 2,30 Mo), bascule au zoom 6, secours local, attribution et zoom/plein écran.
- Radar : orientation par cap disponible, clustering adaptatif, filtres Gold par viewport, source, période, région, altitude et vitesse mesurées ; dernières positions, couches aéroports, METAR, alertes et scores ML. Densité locale d'appareils et grilles Gold d'observations distinctement libellées.
- Replay/Aircraft : trajectoires complètes observées, couleurs altitude/vitesse/temps, segments restants en pointillés, suivi automatique, interruption aux lacunes >15 min, export GeoJSON et liens contextuels.
- Weather : catégories METAR et vent ; Alerts : join sur observation_id ; AI Lab : 32 positions de fin géolocalisées (25 scores historiques, 7 streaming), liens vers Replay. Aucun itinéraire ni mesure inventés.
- Geospatial Density (Analytics) : carrés/hexagones à résolution adaptative, requêtes DuckDB bornées, légende, comptes distincts par périmètre, drill-down exact vers Analytics Studio avec cellule, emprise et filtres. Maximum 350 dernières positions radar, 200 aéroports, 500 cellules. Spark SQL, DuckDB et les pipelines existants conservés.

Fichiers : web-next/components/traffic-map.tsx, geospatial-explorer.tsx, operations.tsx, analytics-studio.tsx, app/globals.css, app/api/geospatial/route.ts, scripts/geospatial_engine.py, geo_grid.py, analytics_engine.py ; world-50m.geojson et NOTICE.txt ; scripts de recette géographique et de régression. Pendant la reprise, seuls le sélecteur de test Replay et son mode de relance isolée ont été finalisés. Les fichiers applicatifs testés précédemment ont été préservés.

## Résultats et performances

| Vérification | Résultat |
|---|---|
| Calculs indépendants et rejets de requêtes invalides | 13/13 PASS |
| Recette géographique dans Edge, accès externe bloqué | 7/7 PASS |
| Régression des onze dashboards | 11/11 PASS |
| Ressources API et liens GX | 13/13 et 7/7 HTTP 200 |
| Analytics Studio et drill-down, navigation, tooltip, responsive | PASS |
| TypeScript, lint et build production (reprise) | PASS |
| Export carte filtrée et Replay | PASS, 323 et 21 features |
| Snapshot, basemap détaillé et secours | PASS, aucune requête externe ; Docker daemon inaccessible ; Live indisponible |

Le dernier échec de régression Replay provenait de la présence de deux boutons contenant « GeoJSON ». Le sélecteur a été rendu exact ; ce seul scénario a été retesté avec succès. Les dix autres résultats et toutes les preuves antérieures ont été conservés.

Gold historique : 267 280 observations, 2 317 appareils distincts ; 10 hexagones ou 9 carrés à 1° dans le périmètre testé. Gold consolidé : 267 368 observations, 2 349 appareils distincts. L'altitude historique absente reste absente (0 observation acceptée par le filtre altitude historique).

Douze réponses géographiques HTTP 200 mesurées lors de la recette Edge : temps de requête SQL min/médiane/max 22,5 / 140,15 / 293,4 ms ; réponse backend complète 791 / 957,5 / 1 691 ms. Mesures locales réelles, sans benchmark de charge ni FPS.

## Preuves et captures

[Tests indépendants](evidence/geo_independent.json) · [Edge](evidence/browser_geo.json) · [Régression](evidence/browser_regression.json) · [API](evidence/api_regression.json) · [Navigation](evidence/navigation_regression.json) · [GeoJSON](evidence/filtered_map.geojson) · [WebGL](evidence/webgl_probe.json) · [Intégrité du fond](evidence/basemap.json).

[Radar](evidence/radar_layers.png) · [Radar historique](evidence/historical_radar.png) · [Replay](evidence/replay_trajectory.png) · [Weather](evidence/weather_categories.png) · [Alertes](evidence/alerts_map.png) · [ML](evidence/ml_map.png) · [Hexagones](evidence/hex_density.png) · [Carrés](evidence/heatmap_density.png) · [Drill-down](evidence/cell_drilldown.png) · [Secours](evidence/fallback.png) · [Mobile](evidence/geo_mobile.png).

## Limites assumées

- Leaflet conservé et migration MapLibre/deck.gl abandonnée pour ce sprint avec accord utilisateur. WebGL2 détecté sur GPU AMD ; aucun benchmark des deux bibliothèques non installées. Vue 2D, fonds pays/coastlines sans tuiles détaillées de voirie.
- Les hexagones sont une grille angulaire planaire et le heatmap une densité par cellules, sans projection équivalente en surface, H3 ni interpolation continue. Les distincts de cellules ne s'additionnent pas.
- Les points historiques sont limités à la dernière position par appareil dans le viewport puis au Top 350 ; recherche locale sur les points retournés. Les couches METAR et anomalies dépendent des exports réellement disponibles ; les positions de fin ML ne constituent pas une carte de danger. Les mesures historiques nulles ne sont jamais complétées.
- Docker arrêté. Aucun entraînement, ingestion, modification des modèles, commit, push ou merge.

Attribution : [Natural Earth, domaine public](https://www.naturalearthdata.com/about/terms-of-use/) ; [source 1:50m](https://github.com/nvkelso/natural-earth-vector/blob/master/geojson/ne_50m_admin_0_countries.geojson).
