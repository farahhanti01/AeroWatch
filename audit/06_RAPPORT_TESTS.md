# AeroWatch · 06 · Rapport de recette

Révision 3df57ab, branche mohammed. Recette commencée le 17 décembre, reprise le 18 décembre 2026 après interruption. Données, volumes et checkpoint conservés. Référence des scénarios : [05B](05B_PLAN_RECETTE_EXISTANT.md).

## Résultats acquis avant la reprise

| ID | État | Résultat et preuve |
| --- | --- | --- |
| R00 | PASS | Docker Desktop 4.99.0, Engine 29.9.3, Compose 5.7.0, WSL2, 8 cœurs/16 threads, 7,377 Gio Docker; Python 3.11.9 et Java 21 hôte. [Environnement](evidence/R00_environnement.txt) |
| R01 | BLOCKED | Fiche sujet et preuves de validation pédagogique non présentes, contributions connues via Git. Fabric exclu sur décision utilisateur du 18 décembre. [Auteurs](evidence/R01_auteurs.txt) |
| R02 | PASS | Deux chargements 61,98 s et 32,28 s, versions Bronze 0 et 1; 267 520 lignes, métadonnées complètes, différence multiensemble CSV/Bronze = 0. [Run 1](evidence/R02_batch_1.json) · [Run 2](evidence/R02_batch_2.json) |
| R03 | PASS | 4 cycles réels, confirmations 16+16+18+15=65, Kafka 1 partition, fichier live 16 au premier cycle, intervalle observé 303 s. Deux cycles supplémentaires monitoring, 14+9, à la suite du rejeu. [Collecte](evidence/R03_collector_final.log) · [Offsets](evidence/R03_offsets_final.txt) · [Monitoring](evidence/R12_collector_cycles.log) |
| R04 | PASS | 65 lignes → arrêt/reprise → 65 lignes (même empreinte, zéro offset dupliqué); rejeu contrôlé du message existant → 66 lignes et 66 offsets uniques. 201,33 s. [Résultat](evidence/R04_result.json) |
| R05 | À reprendre | PostgreSQL initialisé, WAL logical et seuil 250; tentative Connect interrompue sur HTTP 404. [Essai initial](evidence/R05_result.json) |
| R06 | Partiel | Silver historique 267 520, flux 66; 0 rejet réel, test synthétique 0 accepté/1 rejet. GX à exécuter. [Jobs](evidence/R06_R07_R09_execution.txt) |
| R07 | PASS | 267 280 historiques + 65 flux = 267 345; zéro clé répétée; test de priorité synthétique réussi. [Réconciliation](evidence/R07_reconciliation_synthetic.log) · [Vérification](evidence/R09_lakehouse.json) |
| R08 | À reprendre | Image Airflow construite (1241 s), DAG à exécuter. [Build](evidence/R08_build_result.txt) |
| R09 | PASS | 667 lignes Gold horaire, 5065 lignes zones, différence indépendante = 0 pour chaque table. [Vérification](evidence/R09_lakehouse.json) |
| R10 | À reprendre | 253 712 segments, 40 complets; division 31 train/0 test, insuffisante. Prévoir rattrapage des 23 messages Kafka déjà collectés (aucun nouvel appel). [Vérification](evidence/R09_lakehouse.json) |
| R11 | Partiel | HTTP 200, navigateur 16 marqueurs et 16 appareils live; export snapshot réussi. Comparaison snapshot à finaliser. [Web live](evidence/R11_browser_live.json) · [Export](evidence/R11_snapshot.log) |
| R12 | PASS | Deux targets UP; 4 séries PromQL valides et données récupérées via proxy Grafana; dashboard importé 4 panneaux. [PromQL](evidence/R12_promql.json) · [Proxy](evidence/R12_grafana_proxy.json) · [Import](evidence/R12_grafana_import.json) |
| R13 | Partiel | Échantillonnage des services pendant les scénarios, à compléter CDC/Airflow. [Mémoire](evidence/R13_memory.txt) |
| R14 | FAIL | Secret de développement PostgreSQL déclaré dans compose.yaml L73 (valeur non reproduite), gouvernance incomplète. Exclusions des données vérifiées. [Exclusions](evidence/R14_ignored_paths.txt) |
| R15 | À reprendre | Parcours local partiel; CDC et Airflow/ML à terminer. |

Les états intermédiaires seront complétés par les résultats de reprise. Les valeurs Gold et Silver ci-dessus sont le socle initial figé, Bronze versions historique 1 et streaming 3.

## Reprise du 18 décembre

- À la reprise, les sept conteneurs existants étaient tous arrêtés. Les images Airflow, Flink, PostgreSQL, Connect et supervision étaient présentes. Aucun fichier suivi modifié.
- Kafka redémarré depuis son conteneur existant, offset final 89. Connect avait enregistré alert-rules malgré le 404 initial; le connecteur et la tâche sont RUNNING. PostgreSQL conserve la règle et WAL logical.
- Les 23 messages supplémentaires du monitoring ont été consommés sans nouvel appel externe. Checkpoint commit 4, prochain offset 89, Bronze streaming version 4 et 89 lignes. Bronze historique reste version 1. Spark streaming et collecteur arrêtés; les deux entrées sont désormais figées pour la recette Airflow. [Rattrapage](evidence/R04_resume_catchup.json) · [Connect](evidence/R05_resume_connector.json)
- Le test CDC/Flink a effectivement produit ALERTE à 220 puis OK à 250 pour la même observation synthétique 230 m/s et le JobID 7866c19c20f9e508d20bfbe36216b9b7. La suppression et le redémarrage sont en cours de vérification. [Logs](evidence/R05_resume.log)

- R11 snapshot initial validé : JSON/Silver concordent (65 positions, 25 appareils, dernière mesure 22:46:48 UTC), 25 marqueurs, 18 appareils avec trajectoires, un créneau horaire, aucun score ML disponible à cette date. [Contrôle navigateur](evidence/R11_resume_snapshot.json).
- R05 suppression : passage du job Flink en FAILED. Exception racine NPE de SimpleStringSchema à la désérialisation du tombstone Kafka émis lors du DELETE. La démo de variation de seuil réussit, la gestion du cycle CDC complet échoue. [Exception REST](evidence/R05_delete_exception.json).

- R05 reprise après DELETE : second JobID 6689cf9839fde89203454bfe3a106766 également FAILED en relisant les événements CDC depuis earliest. Les événements r=250, u=220, u=250, u=220, d, c=250 sont observés. **Verdict global R05 FAIL** sur suppression/reprise, même si le sous-test nominal dynamique est PASS. Le JSON du harnais porte PASS pour ce seul sous-test et sa sortie WaitRule inclut le texte du log suivi du booléen. Les deux états FAILED et exceptions REST font foi pour les sous-tests restants. Aucun topic ni état réinitialisé. [Résultat](evidence/R05_resume_result.json) · [Jobs](evidence/R05_restart_jobs.json) · [Exception](evidence/R05_restart_exception.json)
- Mémoire observée groupe CDC : Kafka 580,5 Mio, PostgreSQL 62,46 Mio, Connect 857,9 Mio, Flink JM 515,6 Mio, TM 488,9 Mio. Le groupe est arrêté proprement après ce test (volumes et données conservés). [Mesures](evidence/R13_resume_memory.txt)

- R08 runtime : cache partagé Ivy de recette inaccessible au compte Airflow. Premier run recette-resume-20261218-1 échec Silver historique avant transformation (2,60 s), huit tâches aval upstream_failed. Cache interne rétabli, copie des dépendances et accès groupe 0 aux seules sorties générées. [Droits](evidence/R08_delta_permissions.txt) · [Santé](evidence/R08_health_internal_cache.json). Deux nouveaux runs stables sont en cours sur Bronze 1/4.
- R12 confirmé après redémarrage de Prometheus et Grafana sans collecteur. Les quatre séries historiques à UTC 1797548348 sont encore lisibles : débit 0,62832/min, fraîcheur 46,53165 s, erreurs 0, rejets 0. [Relecture](evidence/R12_resume_historical.json).

- R06 PASS après reprise : Silver flux 89 lignes valides, 0 rejet; Silver commune 267 368, zéro clé répétée; 9/9 attentes Great Expectations OK et test latitude 95 détecté. [R06 qualité](evidence/R06_GX_resume_partial.txt). Les données supplémentaires sont les 23 messages réels déjà présents en Kafka, avec un rejeu antérieur.

- R10 premier entraînement réel sur Bronze 1/4 : 253 727 segments, 55 complets, 43 train, 7 test (5 chevauchent la coupure et sont exclus). Silhouettes train k=2 0,7547; k=3 0,6641; k=4 0,7563, k retenu 4. Silhouette test indisponible (un groupe prédit); 7 scores. Run MLflow 7e91120de2714801854856f5d60dc222. [Log ML](evidence/R10_resume_ml_first.txt)

- Run stable 1 : **9/9 success**, 11:55:49–12:00:23 UTC (274,23 s dans Airflow), vérification indépendante code 0. [États](evidence/R08_stable1_states.json) · [Tables](evidence/R08_stable1_delta.json).
- UI MLflow HTTP 200, expérience AeroWatch - K-means trajectoires identifiée; image de consultation déjà présente v2.19.0, tracking entraînement v2.17.2. Montage lecture seule; initialisation du dossier models vide nécessaire à l'UI, sans écraser les runs. [UI](evidence/R10_mlflow_ui.json).

## Verdict final des 16 scénarios

| ID | Statut | Validation finale |
| --- | --- | --- |
| R00 | PASS | Moteur, WSL2, ressources, ports, outils vérifiés. |
| R01 | BLOCKED | Fiche/validation pédagogique et contributions collectives non attestées; Fabric écarté par décision. |
| R02 | PASS | Deux chargements batch 267 520 lignes et zéro différence métier. |
| R03 | PASS | 88 observations réelles (65+23), 4 cycles initiaux plus 2 monitoring; aucun appel supplémentaire le 18. |
| R04 | PASS | Reprise sans duplication des offsets, rejeu contrôlé +1 et rattrapage jusqu'à offset 89. |
| R05 | FAIL | Sous-test seuil dynamique réussi; suppression tombstone et reprise font échouer le job. |
| R06 | PASS | 9 attentes GX, contrôle latitude 95 et quarantaine synthétique. |
| R07 | PASS | Silver finale 267 368 lignes et 0 clé répétée; test synthétique priorité réussi. |
| R08 | PASS | Deux runs comparables, 9/9 chacun, Bronze figée et empreintes identiques. |
| R09 | PASS | 667 KPI horaires, 5068 cellules-heures, différence indépendante 0 sur deux runs. |
| R10 | PASS | Deux trainings et 7 scores identiques, MLflow FINISHED. Silhouette test non calculable car un seul groupe prédit, limitation explicitement documentée. |
| R11 | PASS | JSON, Delta et rendu navigateur concordants 88 positions/33 appareils. |
| R12 | PASS | Quatre panneaux, requêtes Prometheus et proxy Grafana valides, métriques historiques conservées. |
| R13 | PASS | Mesures par groupe, aucune indication OOMKilled sur conteneurs de recette inspectés; pas de test de tous les services simultanément. |
| R14 | FAIL | Secret suivi et contrôles gouvernance non couverts. |
| R15 | PASS | Parcours nominal existant reproduit de la collecte au dashboard, CDC dynamique dans logs, ML et monitoring. Le sous-test de suppression R05 et la gouvernance R14 restent des échecs. Le chemin enrichi Flink→Delta n'existe pas encore. |

**13 PASS, 2 FAIL, 1 BLOCKED** sur 16 scénarios. Les sous-tests positifs ou échecs préparatoires d'environnement sont documentés à part. Cette recette valide le fonctionnement du socle, et la matrice du cahier des charges reste applicable pour les fonctions absentes ou partielles.

## Comparaison Airflow finale

| Mesure | Run recette-stable-20261218-1 | Run recette-stable-20261218-2 |
| --- | ---: | ---: |
| Tâches success | 9/9 | 9/9 |
| Durée dans Airflow | 274,23 s | 255,63 s |
| Bronze historique version | 1 | 1 |
| Bronze flux version | 4 | 4 |
| Bronze historique lignes | 267 520 | 267 520 |
| Bronze flux lignes | 89 | 89 |
| Silver commune | 267 368 | 267 368 |
| Doublons de clé | 0 | 0 |
| Great Expectations | 9/9 OK | 9/9 OK |
| Gold horaire | 667 | 667 |
| Gold zones | 5068 | 5068 |
| Différences SQL indépendantes | 0 | 0 |
| Segments / complets | 253 727 / 55 | 253 727 / 55 |
| Train / test | 43 / 7 | 43 / 7 |
| K retenu | 4 | 4 |
| Scores | 7 | 7 |

Empreintes des données de chaque table testée identiques (compte, somme xxhash64, min et max hash), y compris scores, entre les deux runs. Les versions de sortie évoluent normalement, les versions Bronze restent identiques. Métriques MLflow exactes identiques (silhouettes train 0,7547414466795987; 0,6640700809218593; 0,7562970204236664). Les deux runs MLflow FINISHED sont 7e91120de2714801854856f5d60dc222 et b979da888f8a429dbea8c5fa3b34f03a. Max score affiché 1,590214900578819 (score d'atypie, pas mesure de danger). [Comparaison](evidence/R08_R10_comparison.json) · [Run 2](evidence/R08_stable2_states.json) · [Tracking](evidence/R10_mlflow_runs.json) · [Rendu](evidence/R11_final_snapshot.json)

## Visualisation et ressources finales

Tous les endpoints suivants répondent HTTP 200 : Airflow http://127.0.0.1:8082/health, Prometheus http://127.0.0.1:9090/-/ready, Grafana http://127.0.0.1:3000/api/health, MLflow http://127.0.0.1:5000/, AeroWatch http://127.0.0.1:8765/web/. La carte affiche le snapshot du 17 décembre (88 positions, 33 appareils, dernière 22:58:16 UTC, 24 appareils avec trajectoires). Les données live restent le dernier fichier collecté. Grafana nécessite une plage historique du 17 décembre autour de 22:59 UTC; collecteur arrêté. Flink/Connect/Kafka/PostgreSQL et Spark streaming arrêtés après tests. Les deux jobs Flink sont FAILED après DELETE et relecture, preuves conservées.

| Service actif | Mémoire finale | Pic échantillonné |
| --- | ---: | ---: |
| Airflow | 1,774 Gio | 3201,02 Mio |
| Grafana | 751,5 Mio | 751,5 Mio |
| Prometheus | 76,62 Mio | 140,6 Mio |
| MLflow UI (hors Compose) | 533,8 Mio | 534,8 Mio |
| Total Docker actif (instantané) | ≈3,10 Gio | Pics par service non simultanés |

Serveur HTTP Python hôte actif; mémoire non incluse dans docker stats. Pics Kafka 598,2 Mio, Spark stream 1020 Mio, Spark ponctuel 1040,38 Mio, Connect 868,8 Mio, PostgreSQL 67,77 Mio, Flink JM 515,6 Mio, TM 488,9 Mio, collector 60,88 Mio. Ces mesures sont des échantillons et non des maximums garantis. La machine a 7,377 Gio alloués Docker. En fin de recette, mémoire physique libre Windows 1 303 916 Kio; prudence sur la concurrence des services. Collector exit 137 après arrêt demandé, OOMKilled=false. [Pics](evidence/R13_peaks_final.json) · [Final](evidence/R13_final_memory.txt) · [OOM](evidence/R13_oom_states.txt) · [HTTP](evidence/R15_endpoints_final.json)

## Conclusion

Le chemin brut Spark et la chaîne Delta/Airflow existants sont éprouvés. La démo de seuil dynamique doit être préservée, avec correction prioritaire de la désérialisation du tombstone, gestion de la règle et reprise avant publication Kafka. Les alternatives A+D, la pile Next.js/TypeScript/Tailwind/Leaflet et Power BI Desktop sont les décisions validées par l'utilisateur. Les tests permettent de dimensionner une livraison locale le dimanche 20 décembre, sans changer les sources avant validation du plan. Branche mohammed et main toujours au commit 3df57ab; git diff HEAD et index vides. Aucun fichier suivi modifié, aucun volume/checkpoint supprimé, aucune modification de code fonctionnel.
