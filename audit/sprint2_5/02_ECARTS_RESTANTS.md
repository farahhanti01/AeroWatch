# Sprint 2.5 — Écarts et analyses ciblées

Référence normative : [matrice EMSI](01_CONFORMITE_CDC_EMSI.md). Les contrôles suivants complètent les preuves existantes sans écrire dans Delta, sans lancer de nouveau traitement applicatif et sans redémarrer les services.

## <a id="cube"></a>Cube analytique

**Le cube explicite manque.** Le code inspecté possède des tables Gold et une étoile, ainsi que SQL par heure et par heure/cellule. Le balayage de tous les fichiers Python/SQL/Java applicatifs ne retrouve aucune utilisation de CUBE, ROLLUP, GROUPING SETS ou GROUPING_ID, ni une exposition OLAP équivalente (les fichiers SQL d'un cube n'existent pas). Les données sont déjà exploitées par SQL et par export, ce qui fournit le socle mais ne démontre pas le cube demandé. Le README présente le cube dans l'architecture envisagée.

| Dimension / fait existant | Grain | Volume Gold |
|---|---|---:|
| dim_time | heure UTC, hiérarchie année/mois/jour/heure | 667 |
| dim_region | cellule 1° latitude/longitude | 32 |
| dim_airport | référentiel OurAirports; aéroport proche, nullable dans fait | 86581 |
| dim_aircraft | ICAO24 | 2349 |
| fact_flight_observation | ICAO24 + timestamp position | 267368 |
| fact_air_traffic_hourly | heure globale | 667 |
| opensky_hourly_zone_kpis | heure + cellule | grain confirmé par code |
| fact_flight_anomalies | alerte ou score de segment | 28 (21 + 7) |
| fact_flink_windows | zone + durée + début; fenêtres non additionnables entre durées | 74 |

Sources : lakehouse/build_opensky_gold.py, build_opensky_gold_zones.py et build_dimensional_gold.py; [manifeste final](../sprint2/evidence/manifest_run3.json). Les opérations slice/dice restent possibles à la requête sur l'étoile, mais pas de matérialisation des sous-totaux multidimensionnels ni test de roll-up/drill-down OLAP. Une simple vue ou cube SQL explicite est suffisante, sans serveur OLAP supplémentaire.

Contrôle indépendant, lecture de l'export Gold v2 avec le script [profile_historical.py](evidence/profile_historical.py). 267368 positions, 2349 appareils distincts globaux. Somme des appareils distincts par heure = 13417, par région = 12876, par jour = 10543. Ces trois résultats démontrent concrètement que les distincts ne sont pas additifs. Les positions sont additives à grain disjoint; la vitesse moyenne doit être recomposée via somme des vitesses et nombre de positions avec vitesse (88 vitesses présentes dans le flux, aucune historique), null si aucun dénominateur. Un rapport absent reste null; ne jamais convertir en météo négative ou vitesse nulle. Ne pas joindre les faits d'alertes et les fenêtres directement au fait positions (risque de multiplication). Scores ML et alertes ont des grains différents; une alerte et une notation peuvent concerner la même position sans être deux positions. Les fenêtres Flink 5/15/60 minutes ne sont pas cumulables; la dernière fenêtre peut rester ouverte sans watermark nouveau.

**Correction minimale** : cube Spark SQL CUBE(jour UTC, région, source) basé uniquement sur le fait position et jointure 1:N de la dimension temps si nécessaire; calculer les distincts à chaque grain, conserver grouping_id, mesures additives et dénominateurs, inclure des requêtes de slice/dice, roll-up jour/mois et drill-down heure/cellule. L'aéroport proche peut être une dimension d'analyse au grain détail (ou grouping sets spécifique); appareil sert de dimension de filtre/drill-through et de mesure distincte. Pas de cube dense de toutes les identités. Détail SQL proposé dans 03_PLAN_CORRECTIONS.md, en attente de validation.

## Lambda et Medallion

| Point | État réel et preuve |
|---|---|
| Batch | 267520 en Bronze v1; 267280 positions historiques réconciliées après 240 doublons, fichiers source et ingested_at disponibles. [RAW](../sprint2/evidence/raw_preservation.json) |
| Speed | API vers Kafka RAW, Spark ingest append avec checkpoint, Flink sur le même topic pour alertes et fenêtres; 89 RAW v4, 88 positions uniques, 85 enrichis + 3 DLQ tardifs + 1 doublon. [S1](../sprint1/evidence/final/production_delta.json) |
| Réconciliation | build_opensky_silver.py, union anti-chevauchement par ICAO/time, préférence flux; build_enriched_silver.py joint Flink, conserve les tardifs venant de RAW; Gold 267368, aucun double comptage. [bi_run3](../sprint2/evidence/bi_run3.json) |
| Bronze historique | CSV original suivi dans Git, colonnes en chaînes + source_file + ingested_at; MD5 officiel vérifié. |
| Bronze flux | payload JSON time/state entier par message et topic/partition/offset, Kafka timestamp et ingested_at. Le collecteur décompose le snapshot API en messages, conserve le contenu de chaque state et time; l'enveloppe HTTP originale complète n'est pas conservée. |
| Bronze METAR | payload Kafka intact, topic/partition/offset/timestamp Kafka, 5318; dans payload XML brut, source_url/retrieved_at/snapshot_sha256. Pas de timestamp d'ingestion Delta explicite. |
| Bronze OurAirports | CSV original + SHA + URL + récupération UTC dans source_*; table Bronze 86581 lignes. Pas de champ d'ingestion distinct de la récupération. |
| Bronze résultats Flink | Quatre tables typées avec identifiant, data_origin, timestamp ingestion et metadata source/résultat. MERGE par ID, aucune archive brute complète des messages résultats en parallèle. Les événements OpenSky, à leur grain source, restent conservés dans RAW. |
| CDC | PostgreSQL, Debezium et topic aerowatch.public.alert_rules actifs, source Flink earliest, création/modification/delete et tombstone prouvés. Offsets disponibles de 0 à 19 (19 positions dans l'intervalle, pas une vérification du nombre de valeurs distinctes). Bronze CDC absent. Rétention effective des trois topics vérifiés 604800000 ms = 7 jours, cleanup.policy=delete, retention.bytes=-1; conserver dès autorisation pour éviter une perte de l'historique. [Config](evidence/retention_effective.txt) |
| Qualité | Contrôles Spark avant écriture (coordonnées/temps/identifiant, types, doublons), GE 9 sur Silver commune et 13 sur référentiels/météo/enrichie. DAG écrit les tables Silver puis valide GE. Ce séquencement laisse une version officiellement publiée en cas d'échec GE; correction nécessaire pour le sens strict de « à l'entrée ». [DAG](../../airflow/dags/aerowatch_pipeline.py) |
| Quarantaines | OpenSky history/stream, METAR/airports, DLQ Flink indépendante. Les 19 METAR rejetés et scénario latitude 95 prouvés; les motifs METAR/airports ne sont pas systématiquement détaillés (critères dans code); ajouter motif et lien offset/payload. |
| Gold | Fact/Dimensions, KPI calculés indépendamment, 8/8 empreintes identiques runs 2 et 3, distincts non additifs. Pas de mise à jour continue de Gold, cadence DAG batch et export snapshot documentés; temps réel opérationnel via flux et fichiers live, actualisation métier à démontrer Sprint 3. |

Ne pas confondre la rétention d'état Flink de 24h event-time avec Kafka, fichiers Delta, logs ou conservation RGPD. L'état Broadcast State représente les règles disponibles au traitement; une observation historique rejouée ne reconstitue pas la règle au moment de l'événement. Pour la conformité minimale, archiver le journal CDC intact sans changer la règle ni le groupe Kafka Sprint 1.

## Machine Learning — analyse en lecture seule

### Modèle K-means validé

[MLflow final](../sprint2/evidence/mlflow_run3.json), [API](../sprint2/evidence/mlflow_api_final.json) : 253727 segments, 55 complets pour vitesse moyenne, altitude moyenne, variation altitude, variation cap, variation vitesse, durée et distance. Les historiques ne fournissent ni vitesse, ni altitude ni cap mesurés. Le profil indépendant confirme 253672 segments historiques de 1 à 900 s; différence 55 segments avec le total Gold. Le lot réel flux fournit le petit corpus exploitable du modèle existant.

Coupure temporelle exacte 2026-12-17 22:53:01 UTC (epoch 1797547981), quantile 0,8 des fins complètes. Train : fin strictement avant coupure (43); test : début à la coupure ou après (7); 5 segments traversent la limite et sont exclus. Donc 43+7+5=55. Le découpage garantit non-chevauchement des fenêtres temporelles et scaler ajusté sur train. K choisi par silhouette train 0,6911707827 (K=2), 0,6375991750 (K=3), 0,6387689897 (K=4). Les sept segments test sont dans le même cluster; la silhouette indépendante reste indisponible. Les prédictions du modèle rechargé et l'idempotence des scores sont prouvées, cela ne garantit pas sa pertinence statistique externe. Aucun changement du modèle existant proposé.

### Corpus géométrique historique complémentaire

Lecture de fact_flight_observation.csv v2, Silver commune v5, empreinte SHA-256 547687bac508d48a91ce53b8bf356c04f4286171168ca226db96797b3f7eceda. Le [script de profilage](evidence/profile_historical.py) trie par ICAO et temps, isole source historique, calcule Haversine, azimut initial, variation angulaire circulaire sur deux intervalles contigus et régularité du pas, puis mesure la disponibilité sans entraînement. [Résultats](evidence/historical_profile.json).

| Mesure | Volume observé |
|---|---:|
| Positions historiques uniques | 267280 |
| Appareils historiques distincts | 2317 |
| Paires successives par appareil | 264963 |
| Intervalles de 1 à 900 s | 253672 |
| Paires exclues hors intervalle | 11291 |
| Vitesse estimée ≤250 m/s | 244445 |
| Vitesse estimée ≤350 m/s | 253672 |
| Intervalles admissibles au filtre exploratoire 5–900 s, déplacement >1 m, vitesse estimée 0–400 m/s | 253672 |
| Fenêtres de deux segments contigus admissibles (trois positions réelles) | 240332 |

| Quantile | Durée (s) | Distance (km) | Vitesse sol estimée (m/s) |
|---|---:|---:|---:|
| Min | 75 | 0,08155 | 0,135916 |
| Médiane | 75 | 12,861388 | 170,242406 |
| P95 | 75 | 18,469033 | 244,667384 |
| P99 | 300 | 20,240827 | 265,029623 |
| Max | 900 | 134,967674 | 335,278241 |

Les valeurs de vitesse sont géodésiques entre points, moyennes sur l'intervalle, souvent inférieures au déplacement réellement parcouru sur une trajectoire incurvée, sans altitude, vent ni type d'appareil. Le plafond exploratoire 400 m/s n'est ni une norme physique universelle ni un seuil de sécurité aérienne; aucun segment ne le franchit dans ces données, alors qu'un plafond 250 exclurait 9227 segments. Vérifier les extrêmes (erreur de position, segment trop long, changement de trajectoire, phases au sol) selon le contexte, éviter d'interpréter la vitesse de faible déplacement comme vol. L'azimut géographique n'est pas un cap avion mesuré; encoder sin/cos pour continuité 0/360. Variation angulaire médiane 1,282467°, P95 75,311413°, max 179,997818°; la variation estimée peut contenir des virages réels ou des erreurs. Régularité = |dt actuel − dt précédent| / max(dt actuel, dt précédent); P95=0, P99=0,8. La régularité reflète surtout la cadence d'échantillonnage (75s), donc feature diagnostique ou secondaire. La distance, vitesse estimée et durée sont liées mathématiquement; éviter de surpondérer ces colonnes par défaut. Pas de données synthétiques.

Découpage strict proposé à la journée UTC, 31 jours de juillet 2019 (première position 01/07 02:01:15Z, dernière 31/07 22:53:45Z) :

| Période | Fenêtres à trois points | Avions distincts |
|---|---:|---:|
| Train avant 19/07 00:00 UTC | 144126 | 2039 |
| Validation 19/07-24/07 inclus | 46938 | 1248 |
| Test ≥25/07 00:00 UTC | 49268 | 1274 |
| Fenêtres traversant les coupures | 0 | — |

Fenêtre entière strictement incluse dans le lot, inclure le premier point de la feature de variation et éviter toute mesure future. 1056 ICAO24 communs train/test : séparation temporelle, pas séparation par appareil; interpréter comme généralisation dans le temps et prévoir une évaluation par sous-ensemble d'appareils jamais vus si taille suffisante. Les fenêtres contiguës d'une même période se recouvrent, donc ne pas utiliser split aléatoire ni considérer toutes les lignes comme indépendantes au sens statistique. Entraîner scaler et KMeans exclusivement sur train; choisir K et variables sur validation, évaluer le test final une seule fois. Les thresholds/feature filtering doivent être fixés avant lecture des résultats test définitifs, et documenter que ce profilage est une étude exploratoire déjà réalisée sur toute la période. Modèle complémentaire distinct, aucun changement aux 7 scores actuels. Voir protocole dans le plan de corrections.

## Gouvernance et sécurité

| Élément | Existence / lacune réelle | Action légère proposée |
|---|---|---|
| Catalogue | Manifestes Gold, schémas, dictionnaire partiel; aucun catalogue de toutes les tables réellement consultable vérifié | Générer JSON/Markdown/CSV depuis Delta et contrats, un inventaire par table avec chemins, version, schéma, clés, grain, owners à valider, classement, source, fraîcheur et rétention; prévoir une page statique locale. |
| Dictionnaire | [Contrat BI](../sprint2/05_CONTRATS_DONNEES_BI.md) décrit les champs Gold; manifeste de types | Étendre Bronze/Silver, CDC, unités, nullable, source, règles GE et motifs rejet. |
| Provenance/lineage | URL/hash fichiers OurAirports/METAR, source_file/ingested_at historique, offset/topic/partition RAW, observation_id et offsets Flink, manifest versions partielles et logs Airflow | Un DAG de lineage explicite par version entrée/sortie et run, compléter offset/partition/source sur Silver consolidée. Pas de catalogue automatisé complet existant. |
| Secrets | .env ignoré, OPENSKY_URL configurable; mot de passe PostgreSQL de développement en clair dans Compose suivi (valeur non reproduite), configuration Connect potentiellement visible à qui accède à son API | Paramétrer secrets via variables/env non suivis et fichier exemple sans valeurs réelles, rotation cohérente PostgreSQL/Connect (sur volume existant une modification d'env seule ne change pas le mot de passe de la base). Vérifier absence de fuite de token dans logs/URL, ne pas exposer les droits d'accès historiques. |
| Contrôle des accès | Airflow authentifié, ports interfaces loopback, service PostgreSQL non publié host, double accès interne Docker; pas de politique RBAC/ACL Kafka prouvée ni séparation comptes lecture/écriture | Utilisateur application/lecture séparé des comptes admin, restriction de Docker et répertoires à l'équipe, pas de ports 0.0.0.0, contrôler comptes Grafana/Airflow, interdire accès non autorisé par tests locaux ciblés, authentification pour publication future. |
| Sécurité des services | Kafka PLAINTEXT réseau Compose, interfaces Flink/Connect/MLflow localement accessibles; contrôle de transport/authentication interservices non démontré | Local uniquement et données restreintes; documenter réseau, privilèges minimaux, conditions avant tout exposé public. Aucun besoin de déployer un service cloud pour le jalon local. |
| Rétention | Kafka 7j effective, byte -1, delete; Flink état 24h événementiel; checkpoints conservés, pas de politique de conservation globale des fichiers et exports | Définir durées et motif par type (exemple proposition : données sources/CDC/artefacts internes jusqu'à évaluation + période de recours fixée avec responsable, agrégats dé-identifiés plus longtemps si autorisé), vérifier procédure et purge future autorisée. Aucun VACUUM ni effacement pendant cet audit. |
| RGPD | Pas de registre de traitements ni analyse de ré-identification formalisés; historiques ICAO24/position et flux callsign peuvent être indirectement associés à un propriétaire/personne via données externes | Fiche registre courte, responsable et périmètre juridique à confirmer avec école, finalité pédagogique, droits, canal de demande, base légale à documenter, minimisation, restriction, rétention, processus incident. Pour le dashboard public/exports, supprimer ou pseudonymiser les identifiants et éviter diffusion de trajectoires individuelles identifiables; agrégation géographique/heure pour publication. |
| Licences | Provenance explicite, conditions détaillées incomplètes | Documenter attribution, restriction et autorisation de redistribution, y compris CSV historique suivi Git. Voir ci-dessous. |

### RGPD et conditions d'utilisation

La référence pédagogique impose la conformité RGPD même en local au Maroc. Les principes de finalité, minimisation, conservation limitée, contrôle d'accès et droits guident l'analyse. La loi marocaine 09-08 est également à considérer si traitement de données personnelles; l'équipe/école doit confirmer le responsable et les bases/éventuelles formalités applicables. Les positions et identifiants d'aéronefs ne sont pas systématiquement des données relatives à une personne physique, mais leur croisement avec des registres publics peut créer un risque de ré-identification. Un identifiant pseudonymisé reste potentiellement personnel s'il est recoupable; l'anonymisation ne se réduit pas à un hash. Ce rapport est une analyse technique de risque, les décisions légales et autorisations restent à attester. Sources officielles [CNIL, six principes](https://www.cnil.fr/fr/comprendre-le-rgpd/les-six-grands-principes-du-rgpd), [CNDP loi 09-08](https://www.cndp.ma/wp-content/uploads/2023/11/Loi-09-08-Fr.pdf), [CNDP formalités](https://www.cndp.ma/notifier-un-traitement/).

- CSV historique : Viraj Gala, Fraunhofer FOKUS, *Subset of Opensky Dataset for aircraft trajectories*, DOI 10.5281/zenodo.12751775; région NRW, juillet 2019. MD5 local 76e1be67d133f51d7da08acbaf43b20d identique à la fiche Zenodo. SHA-256 local 1733be23ab285f714a17deeb2886282e76e6289806d17dc1f61ab5d7b012f017. Fichier déjà suivi dans Git, licence de la fiche non vérifiable via accès API et page directe dans cette session. Ne pas présumer qu'une fiche ouverte autorise redistribution. Vérifier licence exacte avant push/diffusion. [Fiche Zenodo](https://zenodo.org/records/12751775).
- OpenSky API : conditions d'usage éducatif/non lucratif, accord écrit requis pour utilisation opérationnelle, restriction de redistribution et dé-identification des publications. Une démo académique interne est distincte d'un produit opérationnel; confirmer auprès d'OpenSky si la collecte automatisée prévue constitue un usage nécessitant accord, et vérifier droit de rejouer/distribuer les données à la soutenance. Éviter tout nouvel appel automatisé tant que le périmètre d'autorisation n'est pas clarifié; aucun appel OpenSky effectué ici. [Conditions officielles](https://opensky-network.org/about/terms-of-use).
- OurAirports : domaine public sans garantie d'exactitude, attribution recommandée par l'équipe. [Conditions](https://ourairports.com/data/).
- METAR : données d'un service NOAA/NWS, politique générale domaine public sauf précision contraire, attribution, pas d'apparence de produit NOAA officiel; vérifier les droits éventuels de sources tierces. API maximum 100 requêtes/minute, snapshots/queries ciblées conformes aux pratiques de limitation observées. [Disclaimer NWS](https://www.weather.gov/index.php/disclaimer), [API AWC](https://aviationweather.gov/data/api/).

## Airflow et supervision

Le DAG aerowatch_lakehouse est composé des tâches ensure_history_bronze, load_reference_weather, build_opensky_history_silver, build_opensky_stream_silver, build_opensky_silver, validate_opensky_silver, build_enriched_silver, validate_enriched_silver, build_opensky_gold, build_opensky_gold_zones, build_opensky_trajectory_segments, train_opensky_kmeans, build_dimensional_gold, export_dashboard. Une tentative supplémentaire et 30 s de délai, max_active_runs=1, horaire facultatif via AEROWATCH_DAG_SCHEDULE. Trois runs 14/14, 42 tâches réussies, deux dernières sorties 8/8 identiques ([run 3](../sprint2/evidence/airflow_run3_state.json), [idempotence](../sprint2/evidence/idempotence_final.json)). DAG dépend de référentiels/offsets déjà préparés : fetch_sprint2_sources.py hors DAG, adéquat au run figé, mais procédure d'ingestion reproductible à intégrer (tâche de vérification/acquisition paramétrable, pas d'appel automatique pendant recette). Intégrer le cube, gate qualité, catalogue et modèle complémentaire en jobs batch; les flux continus restent autonomes. Un échec technique du modèle reste un échec; données insuffisantes gérées via statut MLflow permettant KPI. Exports partagés: éviter runs concurrents et afficher le timestamp/versions.

Streaming : Spark brut et résultats définis Compose avec restart unless-stopped et checkpoints; Kafka, PostgreSQL, Connect, JobManager et TaskManager définis; Flink JAR soumis manuellement, REST 8081, procédure de restauration checkpoint dans guide Sprint 1, métriques REST. Aucun healthcheck Compose généralisé ni relance automatique du job après recréation JM. Collecteur OpenSky boucle 300 s, timeout 30 s, pas de collecte si service arrêté. État courant : Flink et Connect actifs, Spark résultats actif, collecteur et Spark brut arrêtés volontairement; Grafana et Prometheus arrêtés. Voir [état](evidence/containers.txt). Le démarrage par groupes et capacité 7,377 Gio sont déjà prouvés.

### Grafana : métriques existantes et preuve réelle datée

| Panneau | PromQL exacte | Résultat historique R12 | Écart |
|---|---|---|---|
| Débit Kafka messages/min | 60 * rate(aerowatch_messages_confirmes_total[15m]) | 0,6285 msg/min | producteur OpenSky uniquement |
| Âge dernière publication | time() - (aerowatch_derniere_publication_timestamp_seconds > 0) | 46,72 s | âge collecte, pas âge event-time/Gold |
| Erreurs collecte | aerowatch_erreurs_collecte_total | 0 | compteur local depuis démarrage |
| Rejets Silver | aerowatch_rejets_silver | 0 | dernier compteur Silver OpenSky seulement |

Prometheus scrape localhost:9090 et collector:8000 toutes les 15 s. Gauge de rejets lit stream_rejects.txt (NaN si absent). Quatre panneaux importés et quatre requêtes confirmées via proxy Grafana; échantillon historique et non mesure courante. [PromQL](../evidence/R12_promql.json), [Import](../evidence/R12_grafana_import.json), [Proxy](../evidence/R12_grafana_proxy.json). Flink compteurs aerowatch_duplicate_keys et aerowatch_expired_keys prouvés par REST, aucun scrape Prometheus Flink en place. Dashboards restent à actualiser avec monitoring Sprint 4.

Priorité Sprint 4 obligatoire pour démonstration : panneau up/absence de série, âge des dernières données réelles par source, lag Kafka/offsets Spark, état/checkpoint Flink, DLQ/rejets par flux, date et résultat DAG/Gold, métriques météo, utilisation mémoire locale. Source REST ou fichier état/Prometheus via un petit exporteur local, pas d'installation lourde. Réimporter le dashboard existant puis vérifier chaque série en conditions de démo avec données datées et preuve de fonctionnement. Toute métrique additionnelle avancée au-delà de santé, fraîcheur, débit, rejets et reprise est facultative.

### Référentiel de validation pour le futur cube

Une deuxième vérification indépendante du fait Gold calcule les huit ensembles de regroupement attendus SANS Spark SQL ni table créée. Le total attendu est 675 lignes, détail 272 cellules jour/région/source, puis 272, 32, 32, 32, 32, 2 et 1 selon les masques 0 à 7 (bit source = 1, région = 2, jour = 4). Chacun des huit niveaux a exactement 267368 positions, 88 vitesses renseignées, 58 météo et 267323 aéroports proches. Le masque 7 a 2349 avions distincts globaux; les deux sources séparées totalisent 2350 distincts (un appareil présent dans les deux sources). La somme de toutes les lignes du cube compterait le fait huit fois. Contrôle et valeurs réellement calculées : [profile_cube.py](evidence/profile_cube.py), [cube_expected.json](evidence/cube_expected.json). Ce résultat est une référence indépendante de recette pour le SQL proposé, et ne démontre pas encore l'implémentation du cube Spark.
