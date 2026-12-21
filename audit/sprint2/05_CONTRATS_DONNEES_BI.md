# Sprint 2 — contrats des données BI et opérationnelles

## Power BI Desktop
Les exports CSV UTF-8 se trouvent dans data/delta/exports/bi. Chaque ligne du manifeste décrit la version Delta, le schéma, la clé et le nombre de lignes. Charger chaque CSV séparément via Obtenir les données > Texte/CSV, UTF-8, séparateur virgule; définir les IDs, dates, décimaux et champs nuls conformément au manifeste. Les nombres sont au format invariant (point décimal), choisir la culture anglaise américaine pour leur conversion si nécessaire.

| Table | Grain / clé primaire | Relations |
|---|---|---|
| dim_time | heure UTC / time_id (epoch secondes) | 1:N vers les faits portant time_id |
| dim_region | cellule lat/lon d'un degré / region_id | 1:N vers observation et anomalie |
| dim_airport | identifiant OurAirports / airport_id | 1:N vers observation et anomalie, facultatif (null) |
| dim_aircraft | ICAO24 / icao24 | 1:N vers observation et anomalie |
| fact_flight_observation | une position / observation_id = ICAO24:epoch | time_id, region_id, airport_id, icao24 |
| fact_air_traffic_hourly | une heure globale / time_id | dim_time uniquement |
| fact_flight_anomalies | événement alerte ou score de segment / anomaly_id | mêmes dimensions, observation_id pour traçabilité |
| fact_flink_windows | zone + durée + début / event_id | grain indépendant; filtrer fenêtre et durée séparément |

Créer les relations en sens unique dimension vers fait, cardinalité 1:N. L'aéroport proche est la référence géographique actuelle à moins de 50 km, même pour les observations de 2019; aucun départ ni destination n'est déduit. Pour les fenêtres Flink, une cellule correspond à zone; les durées se recouvrent, donc filtrer une durée avant toute somme. Les scores ML sont des distances au centre d'un cluster, chaque ligne ML représente un segment noté.

### Mesures DAX proposées
```dax
Positions = COUNTROWS(fact_flight_observation)
Appareils distincts = DISTINCTCOUNT(fact_flight_observation[icao24])
Vitesse moyenne m_s = AVERAGE(fact_flight_observation[vitesse_m_s])
Positions météo = COUNT(fact_flight_observation[weather_age_s])
Couverture météo = DIVIDE([Positions météo], [Positions])
Alertes vitesse = CALCULATE(COUNTROWS(fact_flight_anomalies), fact_flight_anomalies[anomaly_type] = "FLINK_SPEED")
Segments notés = CALCULATE(COUNTROWS(fact_flight_anomalies), fact_flight_anomalies[anomaly_type] = "ML_ATYPICALITY")
Score moyen = AVERAGE(fact_flight_anomalies[score_atypicite])
```

Les mesures distinctes sont calculées à partir des positions, éviter la somme des distincts horaires. Pour le graphe temporel, utiliser dim_time[hour_utc]; pour la carte utiliser latitude/longitude de fact_flight_observation ou lat_cell/lon_cell de dim_region. Les champs météo nuls représentent une absence de rapport compatible.

## Contrat opérationnel Next.js
Le JSON existant dashboard.json et positions.json sont conservés. Nouveaux exports sous data/delta/exports/operations, tableaux JSON à lire localement. positions.json contient les positions réelles du flux uniquement, clé observation_id, position_time (UTC epoch secondes), ICAO24, coordonnées, vitesse en m/s, altitude m, cap degrés, enrichissement Flink, météo, distance/âge. Grouper et ordonner les positions par ICAO24/position_time pour les trajectoires; choisir la plus récente pour la carte. alerts.json contient les alertes Flink réelles avec observation_id et seuil; windows.json les agrégats par zone/durée. scores.json contient les scores de segments avec identifiant observation_id et segment_start. La fraîcheur dépend de max(position_time) comparé au temps UTC courant; un replay ancien reste signalé ancien. Les mêmes faits ne doivent pas être additionnés entre les interfaces. Aucun développement graphique dans ce sprint.

## Dictionnaire des variables importantes

| Champ | Type / unité | Interprétation |
|---|---|---|
| observation_id | texte | ICAO24 normalisé et seconde UTC de position |
| position_time / position_at | entier epoch s / timestamp UTC | instant de la position |
| latitude, longitude | double degrés | coordonnées réelles |
| altitude_m | double m | altitude mesurée, null si indisponible |
| vitesse_m_s / cap_deg | double m/s / degrés | vitesse et cap observés |
| source | texte | historique ou flux |
| airport_id, airport_distance_km | entier / double km | référence proche (max 50 km) |
| station_id, observed_at, weather_event_id | texte / UTC / texte | rapport METAR réellement associé |
| weather_age_s, weather_distance_km | secondes / km | âge non négatif <= 7200, distance <= 100 |
| temp_c, visibility_m | °C / m | température et visibilité du rapport |
| wind_speed_mps, wind_dir_degrees | m/s / degrés | vent de station, direction null si variable |
| pressure_hpa | hPa | réglage altimétrique issu de altim_in_hg |
| wx_string, flight_category | texte | phénomènes météorologiques/catégorie |
| flink_decision, rule_id, threshold_mps | texte / texte / m/s | règle et décision disponibles lors du traitement Flink |
| score_atypicite | double | distance au centre du cluster sur les variables standardisées |
| position_count, distinct_aircraft, speed_count | entiers | comptes à la granularité spécifiée |

Contrôle indépendant du premier export : 667 heures, 32 régions, 86 581 aéroports, 2 349 aéronefs, 267 368 observations, 667 faits horaires, 28 faits anomalies/scores, 74 fenêtres Flink. Schémas détaillés dans data/delta/exports/bi/manifest.json et preuve audit/sprint2/evidence/manifest_run1.json.
