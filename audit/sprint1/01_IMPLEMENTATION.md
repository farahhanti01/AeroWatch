# Sprint 1 · 01 · Implémentation

Révision de départ 3df57ab, branche mohammed. Sprint autorisé le 18 décembre 2026. Références 06, 06A, 06B, 08, 09 et 10 relues. Périmètre DEV-01 à DEV-05 et tests ciblés. Architecture A+D locale.

## État initial vérifié

main et mohammed pointent sur 3df57ab. Bronze historique version 1, stream version 4, checkpoint brut commit 4/offset 89. Airflow, Grafana, Prometheus et MLflow UI initialement actifs; groupe Kafka/CDC/Flink et Spark stream arrêtés. Docker 7,377 Gio. Le JAR historique reste suivi et sera conservé. Un nouveau répertoire de build ignoré contient le JAR Sprint 1.

Le défaut réel de suppression identifié en recette est la NPE de SimpleStringSchema sur une valeur Kafka null. La validation conserve le scénario 220/250, ajoute DELETE, tombstone, réinsertion et reprise. Les fixtures utilisent un préfixe Kafka distinct et des chemins de données de test distincts.

## Implémentation réalisée

- Nouveau build Maven Java 17 dans target/sprint1 (JAR Farah préservé), six JUnit PASS; première compilation a échoué sur nom enum API checkpoint, corrigé avec CheckpointConfig.ExternalizedCheckpointCleanup de Flink 1.20.5. Build package réussi. SHA-256 local/deploy identiques (evidence/jar_hash.json).
- SpeedAlerts conserve Broadcast State et règle high_speed; RecordDeserializer préserve key/value null et métadonnées, parse CDC r/c/u/d et tombstone clé. Suppression retire règle; sans règle pas d'alerte, événement enrichi RULE_UNAVAILABLE. JSON métier invalide vers DLQ. Les seuils numériques restent en m/s.
- Event time position_time seconds→ms, watermark 30 s par défaut (fixture 5 s), idleness 60 s, dédup clé normalisée ICAO24/epoch, état libéré par timer event time, retard <= watermark dirigé DLQ. Branche fenêtres indépendante des watermarks CDC, 5/15/60 min par cellule 1 degré. Sorties Kafka AT_LEAST_ONCE, identifiants stables, checkpoints Flink exactement une fois et rétention externe.
- Nouveau lecteur Spark multi-requêtes, une table typée et un checkpoint distinct par contrat. MERGE insert-only par event_id après dédup micro-lot. Table raw et lecteur initial inchangés. Compose ajoute service spark-flink-results et stockage checkpoints Flink.

## Reprise du 18 décembre 21h UTC

Inspection après interruption : quatre fichiers suivis modifiés (.gitignore, compose.yaml, flink/pom.xml, SpeedAlerts.java) et trois fichiers sources/tests ajoutés (FlightEvents.java, FlightEventsTest.java, load_flink_results.py). main et mohammed inchangées à 3df57ab. Les premiers tests Spark se sont terminés avant l'arrêt : 8 événements enrichis, 1 alerte, 6 fenêtres, 2 DLQ dans quatre tables, offsets uniques, reprise du topic alertes de 1 à 2 avec empreintes identiques. Bronze historique 267520/v1 et brut 89/v4 conservés. Preuve evidence/spark_resume.json.

Le JAR compilé à 12:35 contient la rétention de 24 h. Le second namespace sprint1.final n'avait pas encore été créé, seuls les deux scripts de test étaient préparés. Docker Desktop arrêté à la reprise; redémarrage normal sans suppression.

Ajout minimal de deux compteurs sur l'opérateur Deduplicate pour prouver effectivement la rétention et le nettoyage par timer : aerowatch_duplicate_keys et aerowatch_expired_keys. Rebuild Java release 17 et tests JUnit (evidence/final/maven_build.log), pas de changement aux autres algorithmes.

## Validation Flink finale

JAR final SHA-256 `7265584c5ef7f5f6ad28a2d0b07ce01f7cdf3a1f62875752f094ef90018e8983`, identique dans le conteneur. Les compteurs sont observables via REST Flink, par sous-tâche. La rétention utilise l'horloge événementielle, sans expiration sur la seule horloge système. Le deuxième scénario est exclusivement synthétique, dans `sprint1.final.*` et `data/delta/test/sprint1_final/flink_results`.

## Contrats et limites opérationnelles

Les quatre topics de production sont aviation.flights.enriched, aviation.alerts, aviation.traffic.windows et aviation.dlq. Leurs tables Delta sont enriched, alerts, traffic_windows et dlq sous data/delta/bronze/flink_events. Chaque table a un checkpoint sous checkpoints/flink_results. Le schéma version 1 expose data_origin et event_id, les observations/alertes/DLQ conservent le topic, la partition et l'offset d'origine. Delta conserve aussi topic, partition et offset du résultat Kafka.

Les identifiants sont ICAO24:position_time pour une position, position:rule_id pour une alerte, durée:zone:début pour une fenêtre et topic:partition:offset pour la DLQ. Les fenêtres sont des fenêtres fixes à durée 5/15/60 minutes, les zones sont des cellules d'un degré. Les sinks Kafka sont AT_LEAST_ONCE et les reprises peuvent republier un résultat. Delta rend l'insertion idempotente par clé métier. Le seuil est appliqué selon la règle CDC disponible lors du traitement, avec décision RULE_UNAVAILABLE en son absence. Le rejeu d'une observation historique ne reconstitue pas l'historique des règles à son horodatage. Quand le watermark ne progresse plus, les fenêtres encore ouvertes et les timers événementiels attendent les prochains événements. Le job utilise une parallélisation de 1 pour l'environnement local.
