# Sprint 2 — reprise
Démarrage du Sprint 2 autorisé. Sprint 1 préservé. Sources officielles et snapshots à récupérer, puis transformations, qualité, Gold et ML, orchestration.
## 21:25 UTC
Ingestions officielles réussies (5 196 METAR cache, 122 METAR ciblés, 86 581 aéroports). Première persistance et enrichissement réussis; aucun rattachement météo incohérent. Les ajouts ciblés seront intégrés dans les runs Airflow. Services Sprint 1 suspendus avec checkpoint Flink sauvegardé dans evidence/flink_checkpoint_before.json; Kafka actif. Airflow démarré.
## 21:30 UTC
Run Airflow 1 : 8 tâches réussies (références, trois Silver originales, GE originale, Silver enrichie et GE nouvelle, historique vérifié). 58/88 positions flux associées à une météo réellement compatible. Le Gold historique puis le ML et Gold dimensionnel restent en cours. Le script de suivi automatique déclenchera le deuxième run après vérification des exports du premier.
## 21:35 UTC
Run 1 terminé SUCCESS (14/14). Contrôle indépendant des huit exports CSV PASS : evidence/bi_run1.json. MLflow 106474b006ba44b0932b0d173279631b, K=2, 43 train, 7 test, 7 scores, prédictions rechargées identiques, silhouette test non calculable. Run 2 déclenché par le suivi, qui comparera les empreintes métier. Le collecteur reste arrêté.
## 21:42 UTC
Second DAG : 12 tâches terminées et réussies. Deuxième MLflow terminé avec métriques d'entraînement identiques (run 2cd99f81366747f9a12b8207a59ec7df), scores et rechargement vérifiés localement. Gold dimensionnel et export dashboard encore en cours. Bronze brut version 4 et historique version 1, leurs empreintes et offset 89 préservés (raw_preservation.json).
## 21:44 UTC
Run 2 SUCCESS (14/14). Contrôle BI indépendant PASS. Comparaison avec run 1 égale sur 7/8 tables; différence dim_airport due au schéma ICAO/GPS corrigé en cours du premier run. Run 3 lancé sur le code strictement identique au run 2, mêmes sources figées. Comparaison finale attendue entre runs 2 et 3 dans evidence/idempotence_final.json. Ne pas relancer les runs déjà terminés.
## 21:52 UTC
Run 3 : 12/14 tâches SUCCESS. MLflow 3385d51a31914ff3825115336453ab94 reproduit les métriques du run 2 et le rechargement. Dernières tâches Gold/export en cours. Script de restauration contrôlée des services Sprint 1 prêt dans evidence/restore_streaming.ps1 (checkpoint 63 vérifié).
## 21:54 UTC
Run 3 SUCCESS (14/14), comparaison des runs 2 et 3 sur le code final PASS 8/8 empreintes identiques. Le référentiel final a été recontrôlé contre le fichier officiel. Reprise des services Sprint 1 en cours depuis checkpoint 63, collecteur toujours arrêté.

## État final
Tous les runs 1/2/3 SUCCESS. Finalité de l'idempotence runs 2 et 3, 8/8. JAR Sprint 1 intact, reprise Flink job 9cc5206d84b875438d31b76e3628cddd depuis checkpoint 63, checkpoint 64 COMPLETED; Kafka offsets inchangés. Spark résultats actif, PostgreSQL/Connect actifs, Airflow et MLflow accessibles. 5,51 Gio mesurés sur 7,377 Gio. Le collector et Spark brut sont arrêtés; aucun appel OpenSky nouveau. MLflow final 3385d51a31914ff3825115336453ab94 FINISHED. Source météo figée à offset 5318, fichiers dans data/raw/sprint2, exports dans data/delta/exports/bi et operations. Branche mohammed, main et HEAD 3df57ab. Aucun commit, push, merge ni réinitialisation de volume/checkpoint. Sprint 2 clos sous réserve de la validation utilisateur; silhouette test indisponible. Attendre validation avant Sprint 3.
