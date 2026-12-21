# Sprint 2.5 — Plan de corrections minimal, à valider

Livraison dimanche 20 décembre. Ce plan liste des corrections nécessaires et tests d'acceptation; aucun code n'a été changé. Branche mohammed, conserver main et l'ensemble des outputs/checkpoints. Priorité aux exigences explicites du professeur. Temps estimé de travail actif et ordre suggéré; les longues exécutions Spark/Airflow sont séquencées sur 7,377 Gio Docker.

## Porte avant Sprint 3

| ID / priorité | Exigences | Correction et fichiers pressentis | Dépendance / durée | Validation attendue |
|---|---|---|---|---|
| C1 / P0 | E05, E39 | Nouveau lakehouse/build_analytics_cube.py, réutiliser fact_flight_observation et dim_time. Cube Delta Gold et requêtes SQL OLAP; inclure manifeste/export utile au futur BI et ajouter tâche DAG après Gold | Gold v2, 45–75 min | Huit niveaux, 675 lignes sur entrées figées, 267368 positions par niveau, 2349 appareils globaux, 58 météo, 88 vitesses. Slice/dice et roll-up/drill-down cohérents. |
| C2 / P0 urgent | E34–36 | Nouveau lecteur Kafka CDC append-only/checkpoint isolé ou lecture batch bornée quotidienne avec MERGE par topic/partition/offset. Binaire clé/value nullable, headers si disponibles, Kafka timestamp, ingested_at, source_topic, partition, offset. Table distincte bronze/cdc_alert_rules, sans toucher au topic ou à l'état Flink. Corriger ingested_at de METAR/OurAirports lors des futurs chargements, et conserver payload Kafka des résultats Flink si nécessaire via archive brute distincte. | Kafka existant, 50–90 min; CDC à archiver avant expiration | Lecture depuis earliest, vérification des bornes actuelles et présence des d/tombstones, compte vérifié par offset; reprise sans duplication, inchangé RAW/checkpoint existants. Couvrir une fixture isolée de tombstone sans modifier règle réelle. Documenter toute perte historique si offset initial n'est plus 0. |
| C3 / P0 | E04, E37–38 | Refactor minimal des scripts Silver/validate : préparer DataFrame candidat, appliquer les attentes existantes avec GE avant écriture cible, disposer règles Spark/quarantaines et motifs, vérifier GE de la consolidation + météo/airports avant publication respective. Réutiliser méthodes de validation; éviter de supprimer les scripts actuels (le DAG peut conserver vérification post-écriture utile). | Bronze, 90–150 min | 22 attentes inchangées sur données réelles; fixture invalide dans chemin test, GE refuse, ancienne version cible inchangée, rejet motivé, aval bloqué. Vérifier idempotence Gold existante. |
| C4 / P0 | E08, E27 | Nouveau build_historical_motion_features.py et train_historical_motion_kmeans.py dans lakehouse, tables/version/runs MLflow séparés du Sprint 2; protocole ci-dessous. | Gold position v2 (ou Silver v5), 90–150 min, calcul Spark en local avec services lourds suspendus | Au moins un modèle complémentaire MLlib, découpage temporel strict, modèle/rechargement, test indépendant avec silhouette si valide, métriques train/val/test et tailles de clusters. Préserver scores et pipeline validés; si limite réelle, statut et explication. |
| C5 / P0 avant diffusion de données | E13–15, E41 | Catalogue léger (JSON/Markdown/CSV) et registre des risques données, contrôle droits, attribution et licence OpenSky/Zenodo; externaliser secret Compose et protéger accès local, préparer règles de pseudonymisation/agrégation des exports destinés à la présentation. | Validation responsable/enseignant pour droits, environ 60–90 min technique/documentaire; délai humain non estimé | Catalogue consultable, droits et source exacts, secret hors Git nouveau, test accès local, procédure de retention approuvée. Ne pas démarrer collecte ou partager identifiants individuels publiquement sans décision sur droits. Pas de rotation en cours de streaming sans procédure validée. |

Estimation corrective avant Sprint 3 : environ 5 h 35 à 9 h 15 effectives (hors attente humaine et exécutions longues). La solution C2 doit être lancée tôt à cause de la rétention Kafka effective, sans attendre la construction des interfaces. C4 peut être fait après C1/C2/C3, avant mise en forme du dashboard; le modèle initial demeure disponible. Si contrainte de temps, privilégier cube, archive CDC, GE gate et évaluation ML réelle. Une incertitude licence/validation professeur doit être remontée à l'équipe; l'audit n'autorise pas sa résolution administrative automatique.

## C1 — proposition SQL minimale

Le SQL suivant est un exemple de conception et une requête à exécuter seulement après validation. Grains CUBE(jour UTC, region_id, source) sur le fait position unique. Le masque GROUPING_ID distingue sous-totaux et valeurs réellement nulles; filtrer un seul masque dans les agrégations de positions. Spark session UTC. Exemple :

```sql
WITH detail AS (
  SELECT to_date(position_at) AS jour_utc, region_id, source,
         icao24, vitesse_m_s, station_id, airport_id
  FROM delta.`/app/data/delta/gold/fact_flight_observation`
)
SELECT jour_utc, region_id, source, grouping_id(jour_utc, region_id, source) AS grouping_mask,
       count(*) AS position_count,
       count(DISTINCT icao24) AS distinct_aircraft,
       count(vitesse_m_s) AS speed_count,
       sum(vitesse_m_s) AS speed_sum_mps,
       avg(vitesse_m_s) AS average_speed_mps,
       count(station_id) AS weather_matches,
       count(airport_id) AS airport_matches
FROM detail
GROUP BY CUBE(jour_utc, region_id, source)
```

Matérialiser sous data/delta/gold/air_traffic_cube, version et grain dans manifeste, sous-totaux marqués, ne pas écraser les faits. Clé logique grouping_mask + dimensions (marquer proprement les ALL). Exactitude des huit regroupements contre [cube_expected.json](evidence/cube_expected.json); total global mask=7, détail mask=0, roll-up sans source mask=1, sans région mask=2, sans jour mask=4. Slice par source=flux et grouping_mask=6 (jour/région agrégés), dice par date/région/source au grain mask=0. Drill-down heure/cellule via fact_flight_observation et dim_time ou opensky_hourly_zone_kpis, roll-up mois depuis les positions avec count(distinct icao24) recalculé; ne jamais additionner les distincts du cube. Ajouter une requête GROUPING SETS jour/heure/mois si nécessaire pour illustrer hiérarchie temporelle. Airport et aircraft restent dimensions de détail/filtre avec SQL sur microfaits. Les alertes, scores ML, fenêtres Flink ont leurs propres grains; utiliser une agrégation indépendante si affichés dans le cube. Pas de connexion Fabric.

## C4 — protocole ML historique complémentaire

- Lire Silver commune version 5 ou fait Gold version 2; sélectionner source=historique. Conserver références de fichier, version Delta, run Airflow et hash de l'export comparé. Utiliser lag partitionné ICAO et ordonné par temps. Candidat 253672 paires 1–900 s et 240332 fenêtres à 3 points avec les filtres exploratoires indiqués; conserver une table séparée de features avec timestamps première/dernière, durée, distance Haversine, vitesse sol estimée, azimut initial sin/cos, variation circulaire (valeur absolue min modulo 360), variation d'intervalle normalisée, motif d'exclusion.
- Filtre fixé avant apprentissage final : intervalle 5–900 s, déplacement >1 m, vitesse estimée positive ≤400 m/s sur les deux segments. C'est un screening exploratoire de qualité, pas un seuil avion certifié. Effectuer vérification manuelle agrégée des extrêmes et des temps sans diffuser les IDs. En cas de changement de seuil/variables, utiliser train et validation uniquement.
- Cohortes testées en profilage : train 1–18 juillet, validation 19–24, test 25–31. Exclure toute fenêtre traversant la coupure (trois dates). Lignes attendues 144126/46938/49268, recoupement d'appareils train/test documenté. Gold ne doit pas être utilisé pour sélectionner des anomalies futures ou ajuster le scaler à toute la période. Éviter de donner au modèle ICAO24, date absolue, lat/lon absolues comme identifiants de fuite; pas de variables à partir d'une observation future. Les 240332 fenêtres ne sont pas toutes indépendantes statistiquement.
- Comparer des configurations simples K=2,3,4,5 sur validation (si clusters non dégénérés), seed fixe, VectorAssembler + StandardScaler entraînés uniquement sur train. Feature set initial recommandé : vitesse géodésique estimée, variation de direction, direction sin/cos et durée; étudier distance/redondance vitesse-durée et régularité à faible diversité sur train avant inclusion. Évaluer silhouette validation, tailles et dispersion des clusters, distance intra-centre; retenir K selon validation et interprétabilité. Ne recalibrer ni seuil ni modèle sur test. Le test final rapporte silhouette seulement si 2≤nb_clusters<nb_test, nombre de segments, distributions par cluster et distance centre médiane/P95/P99, couverture, stabilité temporelle par jour, examen de cas. Sans labels d'anomalies, aucune précision/rappel ni ROC AUC inventés. Un sous-ensemble des appareils inconnus peut être rapporté si pertinent avec effectifs réels.
- MLflow distinct « AeroWatch — historique géométrique » : paramètres et versions/hashes, dates split, features/units, seed, filtres/exclusions, K et métriques train/validation/test, centres, pipeline preprocessing+KMeans et manifeste de scoring. Après rechargement comparer prédictions et scores du même test avec tolérance numérique explicite. Les scores représentent géométrie atypique, non un danger aérien; données historiques d'une autre région et période que le flux marocain, pas de déploiement direct de ce modèle sur le flux 2026 sans validation d'écart.
- Tables Gold séparées des opensky_trajectory_segments/scores validées, par exemple historical_motion_features et historical_motion_scores. Le DAG peut appeler ce model en parallèle logique mais exécution séquencée sur RAM disponible. En cas d'absence de données statistiquement suffisantes, statut MLflow explicite, aucun score de silhouette factice, KPI valides publiables. Test des clés et du modèle, export BI uniquement après validation.

## Sprint 3 — restitution obligatoire finale et choix AeroWatch

| Tâche | Priorité / temps | Réutilisation / validation |
|---|---|---|
| Next.js opérationnel (choix AeroWatch, dashboard métier équivalent requis) | P0, 3–4 h | Reprendre Leaflet HTML/Farah, données JSON réelles, état stale, alertes/scores/météo, positions et trajectoires, aucune donnée fictive. Montrer distinction live et snapshot et 88/33 ou nouveaux chiffres vérifiés. |
| Power BI Desktop (choix AeroWatch pour restitution décisionnelle) | P0, 2–3 h | CSV et dictionnaire 8 tables et cube, relations 1:N, DAX distinct, filtres temps/région/source et tendances. Vérifier KPI par Spark SQL et modèle dimensionnel, ne pas additionner 8 niveaux de cube. Si opération graphique requise, guide exact pour intervention. |
| Contrôle data release | P0, 20–45 min hors validation administrative | Démonstration locale et agrégée, provenance, droits, pseudonymisation de diffusion selon C5. Pas de service payant. |

## Sprint 4 — finir les exigences restantes et soutenance

| Tâche | Priorité / temps | Fichiers / acceptation |
|---|---|---|
| Supervision temps réel Grafana | P0, 1,5–2,5 h | monitoring/prometheus.yml, dashboard existant, petit exporteur si nécessaire; vérifier quatre panneaux et santé, lag, freshness, DLQ, Flink, Spark, météo et Airflow. Démarrage en groupe, absence de série signalée. Preuves HTTP et métriques réelles. |
| Orchestration et reprise finale | P0, 1–2 h de travail actif + durée DAG | DAG après C1–C4, intégrer vérification des sources figées, catalogue/manifestes et export; services continus indépendants avec supervision, doc JAR et restauration. Deux runs figés et suite de checks clés; vérifier mémoire. |
| Gouvernance complémentaire | P0, 30–60 min | Catalogue mis à jour sur code final, accès et rétention, registre/risques/attribution, pas d'audit fictif. Compléter seulement les décisions non résolues C5. |
| Rapport 15–20 pages et présentation 10–15 slides | P0, 2–3 h | Regrouper diagramme final, choix Lambda, résultats, modèle historique si réalisé, qualité/cube et limites, risques/disclaimer de scores; actualiser README/guide. |
| Fiche de proposition/validation et contributions individuelles | P0, validation humaine | Retrouver preuve enseignant et répartition, fiches de chaque membre selon contributions attestées. Nombre et contenu conformes officiel. |
| Démonstration intégrée | P0, 1–2 h | Exécuter ingestion autorisée ou rejeu réel documenté, Bronze/CDC/GE/Silver/Gold/cube, MLflow, DAG, dashboard, Grafana. Vérifier KPI à l'écran et ressources; ne pas retoucher preuves. |
| Livraison Git | P0, 15–30 min | Après autorisation utilisateur et droits de diffusion : vérifier fichiers ignorés et secrets, README reproductible, données ou scripts autorisés, base intacte, commit/push seulement si validé. |

Hors périmètre : Fabric, DataHub/OpenMetadata, Kappa, serveur OLAP supplémentaire, cluster distribué multi-machine, enrichissements facultatifs, nouveaux services payants. Le cahier des charges officiel ne les impose pas. Pas de correction exécutée pendant Sprint 2.5. Attendre validation explicite.
