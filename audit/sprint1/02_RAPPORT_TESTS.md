# Sprint 1 · 02 · Rapport de tests

Résultats enregistrés au fur et à mesure. Les scénarios de référence sont dans audit/06_RAPPORT_TESTS.md. Les commandes et résultats nouveaux seront consignés ici.

## Progression
- Maven : 6 tests, 0 échec, 0 erreur (evidence/maven_build_retry.log).
- Déploiement : JAR local et conteneur SHA-256 identiques, 8bed2f8f9d431e7d27b5b27e1e2a2f43 RUNNING après relecture CDC. Topics sprint1.test.* isolés.

## Reprise : résultats du premier JAR

- Flink contrôlé : 10 assertions PASS, 8 enrichis, 1 alerte, 6 fenêtres, 2 DLQ. Checkpoint 18 restauré, seuils 220/250 et suppression sans crash, événement réel offset 0 rejoué dans namespace contrôlé distinct. [Flink](evidence/flink_integration.json)
- Spark contrôlé : PASS, quatre tables avant/après stables (8/1/6/2), offset alertes 1→2, aucun ID nul/dupliqué, clé Kafka cohérente, Bronze historique et streaming inchangées. [Spark](evidence/spark_resume.json).
- Deuxième JAR build avec rétention 24 h : 6 JUnit PASS à 12:35, puis instrumentation minimale du compteur de nettoyage et rebuild à 21:04–21:05. Le second test vérifie un doublon ancien après restauration et le timer à la frontière 24 h.

## Flink final — PASS

- Maven final : 6 tests PASS, SHA-256 local et déployé identiques ([build](evidence/final/maven_build.log), [hash](evidence/final/jar_hash.json)).
- 11 assertions d'intégration PASS, dont CDC, tombstone, règle absente, désordre toléré, déduplication et fenêtres. Checkpoint 5 restauré dans le job `dd5442010843974ea30d0a22febe8e3d`.
- Compteur de doublons après restauration = 2. Une clé expirée après franchissement de sa date événementielle +24 h, zéro avant. Les trois premières fenêtres comptent chacune 6 positions, 2 avions et 226,6667 m/s en moyenne.
- Kafka : 9 enrichis, 1 alerte, 6 fenêtres, 2 DLQ (retard et JSON invalide). Jeu final exclusivement synthétique.
- [Résultat détaillé](evidence/final/flink_integration.json), [journal](evidence/final/integration.log).
- Ressources du scénario actif : environ 3,75 Gio sur les 7,377 Gio attribués à Docker ([mesure](evidence/final/memory_active.txt)).

## Spark final — PASS

Les quatre checkpoints de résultats atteignent les offsets Kafka 9/1/6/2 avant rejeu. Le message alerte avec clé `a0e001:1767225610:high_speed` a été rejoué : offset Kafka et checkpoint 1→2. Comptages Delta avant/après 9 enrichis, 1 alerte, 6 fenêtres, 2 DLQ, empreintes identiques, aucun ID nul ni dupliqué. Bronze historique 267520/v1 et brut 89/v4 vérifiés indépendamment. [Preuve](evidence/final/spark_resume.json), [schémas et volumes avant](evidence/final/delta_before.json), [après](evidence/final/delta_after.json).

Le traitement des données déjà présentes dans `opensky.states.raw` a été démarré séparément sur `aviation.*` avec le JAR final identique et groupe `aerowatch-flink-v2`. Le job `d30d77605742ca6b6847fe57e11b87da` est RUNNING. Premier relevé Kafka : 85 enrichis, 21 alertes, 74 fenêtres, 3 DLQ. Le chargement Delta réel reste à vérifier. Aucun appel OpenSky.

## Non-régression Spark brut — PASS

Redémarrage du conteneur original spark-stream avec son checkpoint préexistant. Démarrage Structured Streaming confirmé dans les logs. Après observation de 20 secondes, aucun nouvel offset ni transaction : version 4, commit 4, offset 89, hash du journal Delta et hash de l'offset checkpoint strictement identiques. Kafka reste à 89. Les fichiers Farah du lecteur brut, batch, lakehouse, Airflow, web et monitoring sont inchangés au diff. [Preuve](evidence/final/raw_restart.json), [logs](evidence/final/raw_restart.log).

## Isolation — preuve contrôlée

Les quatre tables du scénario final ont exclusivement `data_origin=controlled_test` (9/1/6/2), les sources des enrichis et DLQ sont `sprint1.final.raw` ([Delta](evidence/final/delta_after.json)). Le premier ancien scénario contient une observation réelle volontairement rejouée dans l'espace contrôlé, séparé de Bronze opérationnel. Le groupe réel `aerowatch-flink-v2-observations` atteint offset 89, fin Kafka 89, lag 0 ([preuve](evidence/final/production_observations_group.txt)).

## Production réelle — PASS

Lecture indépendante des quatre Delta de production, toutes version 1. Les quatre checkpoints ont atteint exactement les offsets Kafka : enrichis 85, alertes 21, fenêtres 74, DLQ 3. Toutes les clés event_id sont non nulles et uniques. Origine exclusivement raw_topic, source opensky.states.raw pour enrichis, alertes et DLQ. Les enrichis contiennent 64 décisions OK et 21 ALERT; les trois DLQ sont LATE_EVENT. Le flux raw initial de 89 messages contient un rejeu volontaire historique. Le groupe d'observations Flink atteint 89/89, aucun lag. Bronze historique 267520/v1 et brut 89/v4 demeurent intacts. [Contrôle des offsets](evidence/final/production_spark_offsets.json), [schémas, volumes, clés, origines](evidence/final/production_delta.json), [checkpoint Flink](evidence/final/production_flink_checkpoints.json).

## Verdict final des scénarios

| Scénario | Résultat | Preuve |
|---|---|---|
| 6 tests unitaires et désérialisation | PASS | final/maven_build.log |
| JAR final build et SHA-256 conteneur | PASS | final/jar_hash.json et production_jar_hash.txt |
| CDC création/modification/suppression, tombstones et règle absente | PASS | final/flink_integration.json |
| Watermarks, événements hors ordre et DLQ | PASS | final/flink_integration.json |
| Fenêtres 5/15/60 min et agrégation | PASS | final/flink_integration.json |
| Restauration checkpoint et dédup | PASS | final/flink_integration.json |
| Rétention 24 h et nettoyage de l'état | PASS | final/integration.log |
| Kafka et Delta, schémas et clés | PASS | final/delta_after.json, final/production_delta.json |
| Rejeu/reprise Spark et dédup | PASS | final/spark_resume.json |
| Reprise Spark brut Farah | PASS | final/raw_restart.json |
| Isolation réel/synthétique | PASS | final/delta_after.json, final/production_delta.json |
| Ressources Docker | PASS | final/memory_production.txt |

Aucun FAIL ou BLOCKED restant sur ces scénarios. Une première tentative de copie du JAR dans /opt/flink/usrlib a échoué car le chemin était absent; résolue en utilisant /tmp, SHA identique et job RUNNING. La limite des watermarks en l'absence d'événements et le caractère non historisé des règles CDC sont documentés dans 01_IMPLEMENTATION.md. Le test de reprise du brut porte sur les données conservées et ne sollicite aucun nouvel appel OpenSky. L'observation de ressources est ponctuelle, adaptée à ce petit volume local.

## Dernières mesures et état d'exécution

Le job réel est RUNNING avec 9 tâches actives, checkpoint 20 COMPLETED au relevé final. Debezium alert-rules et tâche 0 RUNNING. Le compteur de déduplication Flink réel est égal à 1 et le compteur d'expiration à 0, cohérent avec la période des données réelles de moins de 24 h (contrôle d'expiration effectué sur le jeu isolé). Bilan des 89 messages RAW : 85 enrichis, 3 événements tardifs en DLQ, 1 doublon supprimé. Mémoire mesurée en production active avec Spark résultats : environ 4,05 Gio sur 7,377 Gio; après redémarrage, environ 3,34 Gio. [Ressources](evidence/final/memory_production.txt), [dernier relevé](evidence/final/memory_final.txt), [compteurs](evidence/final/production_dedup_metrics.json), [Connect](evidence/final/connect_final.json), [checkpoints](evidence/final/production_flink_checkpoints_final.json).
