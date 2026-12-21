# Sprint 2 — tests
Résultats à inscrire progressivement avec preuves réelles. Référence Sprint 1 : Bronze brut version 4, 89 lignes, offset 89 ; historique version 1, 267520 lignes.
## Ingestion officielle
Le cache global a fourni 5 196 METAR et OurAirports 86 581 aéroports; preuve source_ingestion.json. Premier chargement Delta : Bronze aéroports 86 581, Silver 86 581, quarantaine 0; METAR Bronze 5 196, Silver 5 177, quarantaine 19. Premier enrichissement : 267 280 observations historiques et 88 flux, 267 280 et 43 aéroports proches, 85 correspondances Flink, aucune météo compatible avec le cache actuel. Une requête ciblée officielle pour le 17 décembre 2026 vers 23h UTC a ensuite fourni 122 METAR réels; preuve metar_targeted.log. Les deux exécutions Airflow utiliseront ces données supplémentaires figées.
## Chargement figé Airflow run 1
Kafka météo offset final 5318. Delta Bronze METAR v1 : 5 318 ; Silver v1 : 5 299 ; quarantaine v1 : 19. Aéroports Bronze/Silver v1 : 86 581, aucune quarantaine. Le DAG confirme la consolidation originale 267 368 positions (267 280 historiques et 88 flux), aucune clé répétée, et les neuf contrôles GE de Farah réussis. Preuves : reference_delta_run1.json, airflow_run1_state.json et airflow_progress.log. L'enrichissement final est en cours.
## Enrichissement et contrôles qualité du premier DAG — PASS
267 368 observations conservées. Historique : 267 280/267 280 aéroports proches, 0 météo. Flux : 43/88 aéroports (48,86 %), 58/88 météo (65,91 %), 85/88 correspondances Flink (96,59 %). Les 13 nouveaux contrôles GE et invariants temporels/géographiques ont réussi, en plus des neuf contrôles préexistants. Preuves enrichment_run1.txt et quality_run1.txt. Les 30 vols sans météo compatible restent présents. Aucune météo de 2026 associée aux observations de 2019.
## MLflow run 1 — entraînement et rechargement PASS, évaluation silhouette BLOCKED
253 727 segments construits, 55 complets pour les sept variables (0,0217 %). 43 train, 7 test, 5 chevauchant la coupure exclus. K=2 retenu (silhouettes d'entraînement K2=0,6911708, K3=0,6375992, K4=0,6387690). Les sept segments test aboutissent au même cluster, donc silhouette test indisponible. Modèle et preprocessing sauvegardés et rechargés, prédictions identiques. 7 scores réels. Run MLflow 106474b006ba44b0932b0d173279631b, preuve mlflow_run1.json. Les segments historiques sans vitesse, altitude ou cap ne sont pas artificiellement complétés. La faible couverture limite la portée statistique; aucune prédiction de danger.
## Premier DAG complet et exports — PASS
Run sprint2-20261218-01 : 14 tâches SUCCESS, toutes au premier essai. Gold 667 heures, 32 régions, 86 581 aéroports, 2 349 avions, 267 368 positions, 667 faits horaires, 28 lignes anomalies (21 alertes Flink + 7 scores ML), 74 fenêtres Flink. Les huit exports CSV ont été contrôlés indépendamment : clés uniques, relations valides, quantité et KPI exacts par heure, distances aéroport recalculées, rapports météo vérifiés contre les XML officiels et âge recalculé. Preuve bi_run1.json et manifest_run1.json. Le second DAG est déclenché avec les mêmes entrées figées à 5 318 METAR et checkpoint brut offset 89.
## Second MLflow — PASS
Run 2cd99f81366747f9a12b8207a59ec7df, version segments 4. Les mêmes 43/7 segments, K=2, trois silhouettes train exactement identiques, sept scores, prédictions rechargées identiques et silhouette test toujours indisponible. Preuve mlflow_run2.json. Le Gold dimensionnel du second run est en cours.
## Deuxième DAG et comparaison intermédiaire
Run sprint2-20261218-02 SUCCESS (14/14). Les huit tables passent la vérification indépendante et 7/8 empreintes sont identiques au run 1. dim_airport a le même volume 86 581 mais un schéma différent : le premier run avait été lancé avant la correction distinguant le champ ICAO officiel et gps_code; le second contient gps_code et ne substitue plus GPS à ICAO. Preuves manifest_run1.json, manifest_run2.json et idempotence.json. Une troisième exécution est nécessaire pour comparer deux sorties du même code final. Aucune différence métier sur les sept autres exports, y compris observations, KPI et scores.
## Contrôle indépendant OurAirports — PASS
Vérification des 86 581 IDs, noms, types, pays/régions, coordonnées, champs officiels ICAO, IATA et GPS du deuxième export contre le CSV source. Toutes les valeurs concordent. Les SHA-256 des trois snapshots téléchargés correspondent aux métadonnées. Preuve official_source_verification.json.
## Valeurs manquantes observées
Les 267 280 observations historiques n'ont ni vitesse mesurée, ni altitude ni cap ni météo compatible. Parmi 88 observations flux, 1 altitude manque, 45 aéroports proches manquent, 30 rapports météo manquent; vitesses et caps présents. Parmi les 58 observations météo associées, températures, vents et pressions sont présents; 22 visibilités exactes sont nulles (valeur source censurée 6+ milles statutaires, rapport brut préservé), 8 directions de vent sont nulles, 43 codes de phénomènes météo sont absents. La catégorie de vol est présente pour les 58. [Preuve](evidence/missing_values.json).
## Run 3 MLflow
Run 3385d51a31914ff3825115336453ab94, version segments 5, mêmes métriques, mêmes nombres train/test et rechargement PASS. Le Gold final est en cours.
## Idempotence finale — PASS
Run 3 sprint2-20261218-03 SUCCESS (14/14), sans retry. Deux runs complets successifs sur le code final (2 et 3) montrent 8/8 empreintes métier identiques, mêmes comptes et mêmes clés. Les trois runs exécutés totalisent 42 tâches SUCCESS. La différence de schéma initiale du premier run est résolue. Les observations réelles, les KPI, les 21 alertes, les 7 scores et les 74 fenêtres sont stables. Preuves [idempotence finale](evidence/idempotence_final.json), [contrôle indépendant 3](evidence/bi_run3.json), [état Airflow 3](evidence/airflow_run3_state.json).

## Reprise et non-régression Sprint 1 — PASS
Le checkpoint externe 63 a été restauré dans le job 9cc5206d84b875438d31b76e3628cddd, nouveau checkpoint 64 COMPLETED (9/9 sous-tâches). SHA du JAR identique au Sprint 1. Kafka aviation.* conserve ses offsets 85 enrichis/21 alertes/74 fenêtres/3 DLQ, météo 5318; RAW 89. Spark résultats redémarré avec ses quatre requêtes, Debezium connector et tâche RUNNING. Le Bronze historique reste version 1, RAW version 4 avec hashes du journal et checkpoint identiques au Sprint 1. Les neuf tâches Farah et leurs contrôles ont réussi à chaque DAG. [Checkpoint](evidence/flink_after_restore.json), [offsets](evidence/offsets_final.txt), [RAW](evidence/raw_preservation.json), [Spark](evidence/spark_resume_final.log).

## Interfaces et ressources — PASS
Flink 8081, Airflow 8082, Debezium 8083 et MLflow 5000, HTTP 200. Run final MLflow FINISHED selon API (mlflow_api_final.json). Mesures pendant DAG : ~4 Gio sur 7,377 Gio; services combinés à la fin ~5,51 Gio. Le collecteur OpenSky et Spark brut restent arrêtés après leur validation Sprint 1, pour limiter la RAM. Une alerte temporaire d'allocation d'une page Spark de 64 Mio a été relevée pendant la première jointure; le traitement s'est terminé SUCCESS. Aucun échec de conteneur observé durant la recette. Mesures memory_run2.txt, memory_enrichment_run2.txt, memory_steady.txt.

## Verdict final
| Validation | Statut |
|---|---|
| METAR officiel et publication Kafka | PASS |
| OurAirports officiel et provenance vérifiée | PASS |
| Persistance et quarantaine Bronze | PASS |
| Silver typée et déduplication | PASS |
| Cohérence temporelle et géographique | PASS |
| 9 contrôles GE conservés et 13 nouveaux | PASS |
| Schéma dimensionnel, clés et relations | PASS |
| KPI indépendants et absence de double comptage | PASS |
| Entraînement K-means / comparaison K | PASS |
| Sauvegarde/rechargement pipeline et prédictions | PASS |
| Tracking MLflow | PASS |
| Trois exécutions Airflow (42 tâches) | PASS |
| Idempotence code final (runs 2/3, 8/8) | PASS |
| Non-régression et restauration Sprint 1 | PASS |
| Ressources et interfaces | PASS |
| Silhouette indépendante de test | BLOCKED (7 segments, 1 groupe prédit) |

15 PASS, 0 FAIL restant, 1 BLOCKED statistique documenté. Exports et préparation BI disponibles. Le premier écart de schéma aéroport a été résolu et vérifié. Aucun nouveau développement d'interface graphique.
