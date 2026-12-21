# Rapport d'implémentation — Sprint 3.1
Application AeroWatch Aviation Intelligence Platform, onze dashboards. Branche mohammed, reprise des routes publiques existantes. Nouveau design system et navigation par domaine. Aucun changement pipeline, Power BI, Spark, MLflow ou Docker Compose.
| Dashboard | Route | Implémentation |
|---|---|---|
| Aviation Command Center | / | 7 KPI réels, carte, événements récents, barres par jour UTC, couverture et état du pipeline |
| Global Flight Radar | /live | Recherche ICAO24/callsign, filtre météo/alerte, couches aéroports et stations METAR, densité cellules 1°, sélection, trajectoire et plein écran; Live ne présente que des points récents du collecteur, Snapshot Gold par défaut |
| Flight Replay Studio | /replay | Sélection jour/appareil, lecture selon intervalles, 4 vitesses, timeline, profils synchronisés, GeoJSON points et segments sans pont au-delà de 15 min |
| Aircraft Intelligence | /aircraft | Historique individuel, carte, vitesse/altitude disponibles, météo, alertes, scores streaming et historique (comptes et maximum réel du test) |
| Smart Alerts & Event Intelligence | /alerts | Distribution types, dépassements, recherche/détail, règles lecture seule, timeline archive CDC |
| Aviation Weather Intelligence | /weather | Stations filtrables, carte maximum 500, METAR brut et champs décodés, rose des directions observées, couverture du flux, pagination serveur |
| Traffic Analytics & OLAP Explorer | /analytics | CUBE/ROLLUP/GROUPING SETS, granularités, filtres, distincts par cellule uniquement, densité date/région et drill-down |
| AI & Anomaly Intelligence Lab | /ai | Modèles séparés, silhouette/ARI disponibles, PCA réelle descriptive, histogrammes distances et profils des clusters, scores réels, liens MLflow |
| Data Lakehouse Explorer | /lakehouse | 36 tables, couches Bronze/Silver/Gold/quarantaine cliquables, volumes, schémas, versions, métadonnées et lineage documenté |
| Data Quality & Governance | /governance | Scorecards par dataset, contrôles lisibles, filtre échecs, quarantaines, couverture et dates |
| Pipeline Observatory | /health | Chemins Streaming/CDC/ingestion et supervision, 13 sondes services, métriques Prometheus et REST Flink si disponibles, archive vérifiée du dernier run Airflow et volumes Kafka/Flink/Spark |
## Données complémentaires
scripts/export_v2.py (lectures Delta uniquement) : 5299 METAR, 5177 stations distinctes, texte METAR brut, PCA sur 7 segments Streaming v6 et 49268 segments historiques v1, index de 1274 appareils historiques notés. PCA descriptive centrée-réduite par modèle, SVD NumPy, aucun réentraînement, aucun changement des clusters. 7 et 1174 points affichés; histogrammes et profils calculés sur toutes les lignes exploitables. Variance PC1/PC2 : Streaming 51,50%/29,93%, historique 29,79%/18,11%. Le modèle Streaming conserve une évaluation limitée (un seul groupe sur 7 scores). Résultats non assimilables à des risques de sécurité aérienne.
## Limites
Le fond Natural Earth local montre les contours administratifs indicatifs et reste hors ligne. Densité radar = agrégation de positions par cellule, pas une estimation interpolée. La rose des vents compte les directions disponibles dans les stations affichées. Live indisponible lorsque la publication est ancienne; aucun appel OpenSky. Les sources historiques sans vitesse/altitude restent nulles. Services non accessibles indiqués comme indisponibles et métriques courantes nulles; archives de recette explicitement datées. Copilot et globe 3D facultatifs reportés. Power BI hors Sprint 3.1.
