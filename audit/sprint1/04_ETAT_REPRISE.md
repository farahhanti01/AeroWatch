# Sprint 1 · 04 · État de reprise

18 décembre 2026. Branche mohammed, main et HEAD 3df57ab. Aucun commit. État initial et objectifs dans 01_IMPLEMENTATION.md. Bronze et checkpoint brut préservés; tests sur namespace distinct.

## Reprise après interruption
Le premier test est terminé avec PASS dans evidence/flink_integration.json et evidence/spark_resume.json. Docker Desktop était éteint. Les conteneurs, volumes, tables et checkpoints sont conservés. JAR final recompilé avec métriques du nettoyage, deuxième namespace de test sprint1.final en préparation. Aucun commit.

## 21:08 UTC
Le scénario Flink final a terminé avec PASS (11 assertions). Checkpoint 5 restauré, 2 doublons détectés, expiration 24 h prouvée. JAR final déployé SHA identique. Test Delta final lancé, conservez `sprint1.final.*`, les tables `data/delta/test/sprint1_final/flink_results` et `checkpoints/sprint1_final/flink_results`.

## 21:12 UTC
Test Spark final PASS. L'alerte rejouée a été consommée jusqu'à l'offset 2 et les empreintes de toutes les tables sont identiques. JAR final déployé dans /tmp/aerowatch-sprint1.jar (SHA identique) sur le job réel d30d77605742ca6b6847fe57e11b87da. Les sorties aviation.* sont distinctes des tests. Seuil PostgreSQL restauré à 250. Redémarrage du flux brut en cours; Delta réel à vérifier.

## 21:13 UTC
Non-régression Spark brut PASS : version Delta 4, commit 4 et offset 89 inchangés, empreintes identiques avant/après. Le service brut a ensuite été arrêté pour limiter les ressources. Le groupe Flink réel observations est à 89/89, lag zéro. Lancement du lecteur Spark résultats sur aviation.* avec ses nouveaux checkpoints et tables de production. Le job réel reste actif.

## 21:14 UTC — validations terminées

Production : 85 enrichis, 21 alertes, 74 fenêtres, 3 DLQ LATE_EVENT. Les quatre tables sont Delta v1, aucune clé nulle ou dupliquée, origine raw_topic uniquement, checkpoints jusqu'aux offsets 85/21/74/3. Contrôle indépendant dans evidence/final/production_delta.json. Le job Flink réel est RUNNING et le lecteur Spark résultats redémarré sur les checkpoints existants après le contrôle. Le job de test final a été annulé avec son checkpoint externe conservé (evidence/final/checkpoints_final_test.json). Le collecteur reste arrêté, le lecteur Spark brut est arrêté après son test PASS, pour réduire la charge. Les services précédents de recette Airflow, Prometheus, Grafana et MLflow ne sont pas requis pour cette validation et restent arrêtés. Aucun volume ni checkpoint réinitialisé par cette reprise. Branche mohammed, main et HEAD 3df57ab. Pas de commit, push ou merge. Sprint 2 en attente de validation.

Dernier relevé : checkpoint de production 20 COMPLETED, job Flink RUNNING (9 tâches), Connect RUNNING, Spark résultats actif. Six conteneurs actifs, mémoire environ 4,05 Gio en phase de traitement. Preuves containers_final.txt, memory_production.txt, connect_final.json et production_flink_checkpoints_final.json sous evidence/final. Le compteur réel de doublons vaut 1. git diff --check réussi (avertissement de conversion LF/CRLF uniquement).
