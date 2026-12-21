# Sprint 2.5 — État de reprise
Démarrage de l'implémentation autorisée. Code archive CDC créé, premier chargement à exécuter. Branche mohammed. Aucun commit, push ou merge.
## 23:14 UTC
CDC archive PASS 23 lignes/0 doublon et byte-for-byte, test CRUD/tombstone offsets 19..22; checkpoint indépendant. Le script GE partagé, cube SQL, historique ML et catalogue ont été écrits; test isolé de gate lancé dans Airflow. Cube initial Delta écrit mais export permission refusée, corrigée via environnement Airflow. Secrets externalisés. Autorisation précise demandée pour rotation et compte dédié après rejet de contrôle automatique, continuer les travaux indépendants.
## Sécurité — plan de retour arrière avant modification
L'utilisateur autorise explicitement création du rôle CDC, modification du connecteur et rotation du compte admin. Le script security_change.ps1 sauvegarde préalablement la configuration du connecteur (sans mot de passe) dans data/raw/sprint25 ignoré, offsets et publication/slot dans preuves, anciens mots de passe uniquement dans .env ignoré. Le script security_rollback.ps1 restaure l'ancien mot de passe et le connecteur, vérifie son état et désactive le login du rôle dédié sans toucher au slot/publication/offsets/checkpoints. En cas d'échec, rollback automatique; l'ancien secret n'est jamais affiché. Les tests de bout en bout suivront après les runs lourds pour éviter de saturer Docker.
## Reprise du 19 décembre
Docker Desktop était arrêté, redémarré depuis son installation utilisateur. security_rotation.json et preuves indiquent migration terminée hier. Confirmé aujourd'hui : deux connexions TCP avec secrets existants, compte aerowatch_cdc non superuser, REPLICATION oui, SELECT oui, UPDATE non, même slot et publication actifs, connector/task RUNNING, offsets avant/après migration identiques. Pas de nouveau secret généré. Flink restauré depuis checkpoint 311, job 9f46362064666dd3176cdf212a2ea056; JAR Sprint 1 hash conservé. Test de continuité de règle de recette post-migration lancé. Première exécution Airflow interrompue pendant Silver commune : vérifier état réel après démarrage et reprendre les tâches inachevées, sans relancer les tâches en succès.
## 19 décembre 12:29 UTC
Sécurité et continuité CDC post-rotation PASS. Les quatre nouveaux records aux offsets 23–26 sont traités par le job Flink restauré et archivés dans Delta v3 (27 lignes, 0 doublon, byte-for-byte). Checkpoint Flink après test sauvegardé. Kafka et Airflow démarrés; Flink/Connect/Postgres suspendus pour les tâches batch lourdes, à restaurer après. Poursuite du run Airflow 1 existant, aucune nouvelle rotation nécessaire.

## Etat des 13 corrections après récupération
| Correction | Etat réel à la reprise | Preuves ou reste |
|---|---|---|
| 1. Archive CDC | TERMINÉE | 27 lignes, 0 doublon, comparaison binaire, checkpoint dédié; service continu à laisser actif en clôture |
| 2. GE avant Silver | EN COURS | fixture négative PASS, candidats historique/flux/commune et ref/météo publiés; attendre enrichissement/DAG complet |
| 3. Cube SQL | EN COURS | code CUBE/ROLLUP/GROUPING SETS prêt, table cube créée hier; export initial permission refusée; Airflow reprise |
| 4. Lambda Gold | TERMINÉE sur Sprint 2 | 267368 observations, 8/8 empreintes; vérifier non-régression dans les runs |
| 5. ML historique | EN COURS | code écrit, données 240332 profilées; entraînement réel non commencé à l'interruption |
| 6. Evaluation temporelle | EN COURS | découpage prévu 144126/46938/49268; attendre preuve Spark réelle |
| 7. Sauvegarde/MLflow | EN COURS | modèle initial Sprint 2 validé, nouveau modèle à entraîner |
| 8. Catalogue | EN COURS | générateur présent, catalogue à matérialiser |
| 9. Lineage | EN COURS | contrats source→cible et provenance présents, vérifier catalogue réel |
| 10. Sécurité/secrets/RGPD | TERMINÉE technique | migration et tests post-rotation PASS; réserve légale et formalités à confirmer |
| 11. Airflow | EN COURS | 18 tâches chargées, 5 réussies avant interruption, validation reprise |
| 12. Idempotence | EN COURS | monitor reprend run1 existant puis run2 uniquement |
| 13. Matrice EMSI | EN COURS | rapport actualisé après preuves finales |
## 12:41 UTC
Run1 poursuivi depuis les 5 tâches préservées. 13 tâches amont PASS, cube retry 1/2 échoué (JSON Row.count), correction r["count"] et clear ciblé cube/aval uniquement. Cube PASS puis features historiques PASS, 240332 fenêtres (144126/46938/49268). Entraînement historique en cours. Monitor de reprise enregistré dans evidence/monitor_airflow.ps1.
## 12:42 UTC
ML complémentaire run 029525a2c914483f89f208aae05d595e PASS, K=4, test silhouette 0,4079285447, 49268/49268 scores, reload PASS, ARI 0,4984693785. Restent catalogue et export, contrôle indépendant, deuxième run figé.
## 12:45 UTC
Run1 SUCCESS 18/18; vérification indépendante PASS, 3 agrégats 675/702/850, catalogue 36 tables, historique ML 49268 scores, 8/8 empreintes originales identiques au Sprint 2. Second run seul restant pour preuve idempotence.
## 12:59 UTC
Second run : 16/18 tasks success, historique run 25c948cd18ab421f919ceb2719a7e8e8 reproduit exactement empreinte et métriques du run1. Cube PASS sans retry; export et catalogue en cours. Dernière comparaison et démarrage des services encore à faire.
## 13:01 UTC
Deux DAG SUCCESS 18/18, 36 tâches au total. Vérifications indépendantes PASS et idempotence exacte : 8/8 Gold Sprint2, 3/3 cube, scores ML historique, K, volumes 36 tables catalogue. Matrice 45 points actualisée (26 CONFORME, 12 PARTIEL, 0 NON CONFORME, 3 NON VÉRIFIABLE, 4 PRÉVU SPRINT 3/4). Restauration finale des services en cours.

## Etat final validé — 19 décembre
CDC, GE, cube, Lambda, ML historique, évaluation, modèles/MLflow, catalogue/lineage, sécurité technique, Airflow, idempotence et matrice terminés. 15 PASS, 0 FAIL restant, 1 BLOCKED statistique ancien modèle. Matrice 26 conformes, 12 partiels, 0 non conforme, 3 non vérifiables et 4 prévus Sprint 3/4. Deux DAG 18/18, 8 faits Gold identiques référence, 3 OLAP stables, scores historiques identiques, 36 tables catalogue. Flink 3b18be440cbab42a7c8ef92c0268eb91, restauration chk-325 puis chk-327 terminé au relevé, CDC continu et Spark résultats actifs, Connect/Postgres/Kafka actifs. Les quatre interfaces HTTP répondent 200; Airflow web restauré avec un worker. Mémoire finale ~5,92 Gio/7,377. RAW offset 89, CDC 27, source météo 5318; historique v1 et brut v4 préservés. Aucun nouveau secret généré après interruption, anciens identifiants refusés SCRAM, .env ignoré, rollback disponible. main et HEAD 3df57ab, mohammed uniquement, aucun commit/push/merge. Collecteur/stream brut arrêtés, Grafana/Prometheus à Sprint4. Aucun développement Sprint3 commencé. Attendre validation utilisateur.
