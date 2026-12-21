# AeroWatch · 10 · Plan d'implémentation accéléré

Vendredi 18 → dimanche 20 décembre 2026, fuseau Africa/Casablanca. [Architecture](08_ARCHITECTURE_CIBLE_VALIDEE.md) · [Backlog](09_BACKLOG_LIVRAISON_DIMANCHE.md) · [Recette](06_RAPPORT_TESTS.md). Plan uniquement, à approuver avant modification fonctionnelle. L'heure de livraison dimanche n'étant pas précisée, cible interne proposée à 16h locale, marge finale jusqu'à 18h; à adapter à l'heure réelle imposée.

## 1. Base vérifiée et chemin critique

La recette donne 13 PASS, deux FAIL (CDC complet et gouvernance) et un BLOCKED (validation documentaire). Bronze historique version 1, flux version 4, checkpoint 89. Les deux DAG Airflow donnent 9/9, mêmes comptes et empreintes, même tracking et sept scores. La démo actuelle est consultable. La sortie Flink est le principal manque du parcours choisi; le tombstone CDC est une panne réelle à corriger d'abord.

```mermaid
flowchart LR
    P["DEV-01 · préparer environnement"] --> C["DEV-02 · CDC null-safe et reprise"]
    C --> F["DEV-03 · sinks Kafka"]
    F --> D["DEV-04 · matérialisation Delta"]
    F --> W["DEV-05 · fenêtres / dédup / watermarks"]
    D --> X["DEV-06 · exports Gold/alertes"]
    W --> D
    P --> U["DEV-07 · Next.js à partir JSON existant"]
    X --> U
    X --> BI["DEV-08 · Power BI"]
    F --> M["DEV-09 · métriques"]
    D --> T["DEV-10 · recette intégrée"]
    W --> T
    U --> T
    BI --> T
    M --> T
    P --> R["DEV-11 · documentation en parallèle"]
    T --> R
    R --> L["Livraison dimanche"]
```

La matérialisation Delta peut être développée en parallèle dès signature des contrats des sorties Kafka, puis validée avec les fenêtres. Les interfaces et exports peuvent démarrer avec les Gold/JSON déjà éprouvés, avant intégration des alertes. La preuve d'une alerte doit toujours relier les mêmes identifiants événement dans Kafka/Delta/UI/BI, et distinguer une fixture d'une observation réelle.

## 2. Calendrier recommandé (pistes parallèles si trinôme disponible)

Les créneaux sont des fenêtres de travail, avec pauses et marge entre eux. Les responsables A/B/C désignent rôles proposés, à attribuer par l'équipe. Le travail en parallèle demande des fichiers distincts et coordination des contrats. Aucun commit, merge ou changement de branche réalisé pendant la recette et le plan.

| Créneau local | A · ingestion/streaming Flink | B · Lakehouse et ML | C · interface, BI, exploitation | Porte de validation |
| --- | --- | --- | --- | --- |
| Vendredi 18, 13h30–15h | Accord DEV-01, état référence, corriger tombstone | Contrats événements et checkpoint outputs, prépare tests Gold | Contrat JSON, démarrage projet Next.js, schéma export BI | Préservation main/HEAD, contrats convenus, Docker groupes |
| Vendredi 18, 15h–18h | DEV-02 tests update/delete/restart, build isolé | DEV-04 lecteur sorties et schéma sur fixtures locales indépendantes | DEV-07 carte, routes JSON et types à partir du snapshot éprouvé | Flink relit topic historique sans échec et seuils vérifiés |
| Vendredi 18, 19h–21h | DEV-03 sorties enrichies/alertes/DLQ | DEV-04 Delta et dédup, DEV-06 export KPI de base | DEV-07 interactions live/snapshot, premiers tests navigateur | Sortie Kafka structurée, Delta relu, premier écran Next.js |
| Samedi 19, 9h–12h | DEV-05 event time, watermarks et fenêtres, fixtures | DEV-04/06 intégration alertes, table Gold, CSV | DEV-08 rapport Power BI local, types et requêtes | Chemin Flink→Kafka→Delta→Gold démontré |
| Samedi 19, 13h–16h | DEV-05 fin et DEV-09 métriques | DEV-06/07 export alertes et tests SQL/rejeu | DEV-07/08 finalisation, capture KPI, DEV-09 dashboard | Interfaces Next.js et PBIX réelles avec données stables |
| Samedi 19, 16h–19h | DEV-10 intégration streaming/restart | DEV-10 tests Delta/Silver/Gold et DAG stable | DEV-10 comparaison UI/BI/monitoring | Décision go/no-go sur tâches P0 et reste P1 |
| Dimanche 20, 9h–12h | Corrections critiques mesurées seulement | Rejeu final, aucune nouvelle feature instable | DEV-11 rapport, slides, fiches et guide | Scénario complet nominal, limites consignées |
| Dimanche 20, 13h–16h | Répétition démo et collecte preuves | Stabiliser fichiers Gold/JSON et vérification | Répéter soutenance, finaliser PBIX/rapport/diapos | Livraison interne et contrôle final |
| Dimanche 20, 16h–18h | Marge | Marge | Marge | Dépôt et artefacts vérifiés, livraison à l'heure réelle |

P1 DEV-12–18 sont à intégrer seulement si la porte P0 est verte et si l'équipe a de la capacité distincte. Par exemple, le membre B peut enrichir référentiels et dimensions si le contrat des sorties est stabilisé, mais ces travaux ne doivent pas empêcher les tests et exports. Le plan ne crédite aucune tâche avant preuve.

## 3. Si une personne seule exécute le travail

Environ 22–31,5 h P0, plus 3–5 h de marge et temps de finalisation. Vendredi après-midi + samedi + dimanche offrent une fenêtre de calendrier suffisante pour une équipe parallélisée, mais le temps de concentration d'une personne est limité. Cible minimale à démontrer selon capacité : DEV-01→02→03→04→06→07→08→10→11, avec des tranches courtes pour DEV-05 et DEV-09. Si le timebox est dépassé, protéger d'abord l'observation réelle, le CDC robuste, une alerte persistée, l'export CSV et les deux interfaces. Les fenêtres, enrichissements ou contrôles qui restent ouverts doivent être annoncés comme écarts du cahier, et leur report décidé explicitement. Ne pas marquer ces exigences PASS sans tests.

| Porte | Critère de décision | Action si bloquée |
| --- | --- | --- |
| Vendredi 18h | Suppression/tombstone et restart Flink réussis sur topic de recette, deux seuils corrects | Corriger en priorité, aucune dépendance supplémentaire; si problème de binaire, reconstruire en espace isolé; garder démo nominale documentée. |
| Vendredi 21h | Au moins une alerte structurée en Kafka, consumer Spark contractuel en cours; Next.js rend JSON existant | Stabiliser contrats et matérialisation avant enrichissements; interface web de Farah comme preuve existante pendant portage. |
| Samedi 12h | Alerte persistée en Delta et export Gold/CSV stable; fenêtres testables | Délais bornés; si fenêtres non finalisées, isoler le manque et préserver la chaîne nominale. |
| Samedi 16h | Next.js accessible et PBIX ouvert avec mesure concordante, aucune erreur de base | Retirer les ajouts instables du chemin de démo par configuration autorisée, documenter manque; ne pas masquer un échec. |
| Samedi 19h | Récette intégrée et checkpoints démontrés sous mémoire dispo | Dimanche réservé aux corrections P0 prouvées et emballage. |
| Dimanche 12h | Rejeu final stable, preuves et documentation en cours | Freeze fonctionnalités, seuls défauts bloquants et livrables. |

## 4. Démonstration finale visée

1. **Infrastructure**. Windows, Docker Compose et versions des conteneurs, mémoire par groupe. Démontrer état data préservé et architecture locale. 
2. **Streaming**. Publier observation réelle disponible ou rejeu autorisé explicitement identifié; observer topic brut et Spark Bronze. Relever identifiant de test (sans exposer secrets/données sensibles). 
3. **CDC/Flink**. Seuil 220 → alerte sur 230 m/s, seuil 250 → OK au même job; suppression et restauration sans crash; sink Kafka alertes et Delta. Topic de test/fixture correctement signalé; aucune alerte synthétique présentée comme réelle.
4. **Lakehouse**. Bronze/ Silver/ Gold, contrôles GX, dédup et KPI indépendant; deux DAG sur entrées stables. Comparer compte, version et score; si ML non évaluable après nouvelles données, afficher les preuves réelles et expliquer l'insuffisance.
5. **Opérations Next.js**. Carte, positions récentes et historiques, date/état stale, alerte structurée; comparer aux JSON et Delta. 
6. **Power BI Desktop**. Ouvrir PBIX, actualiser CSV Gold, afficher KPI/heure/zone/vitesse et alertes si livrées; valider un indicateur au même grain. 
7. **Supervision et MLflow**. Grafana, Prometheus, métrique Flink et état pipeline, MLflow runs; expliquer silhouette test indisponible si un seul cluster prédit. 
8. **Limites et contributions**. Écarts restants via matrice 04, gouvernance, coûts nuls de service externe, rapport 15–20 pages, slides 10–15 et fiches.

Utiliser un chemin de démo enregistré localement si OpenSky indisponible; conserver les données réelles du 17 décembre déjà disponibles pour le snapshot. Les fixtures de seuil ne doivent pas entrer dans les indicateurs de trafic réel.

## 5. Critères de sortie et sauvegarde

- Git travaille sur mohammed, main préservée. Avant développement, validation par utilisateur de la réutilisation, contrats Kafka et priorités. Par la suite, les opérations Git d'écriture dépendent de son autorisation et du processus d'équipe.
- Chaque tâche DEV fournit preuve, statut PASS/FAIL/BLOCKED et versions; test de non-régression du socle, notamment R02, R04, R06–09, R11–12, et P-04 corrigé avec tests positifs/négatifs.
- Les données et checkpoints de recette ne sont pas réinitialisés. Les tests d'évolution travaillent sur un espace isolé ou nouveaux topics/checkpoints, et les migrations sont vérifiées avant emploi du chemin normal.
- Pas de service payant, Fabric hors périmètre. Power BI Desktop 2.159.1231.0 et Node/npm vérifiés. Prévoir l'actualisation du PBIX local par l'équipe; pas de publication cloud.
- Contrôler la capacité 7,377 Gio Docker, séquencer les services et conserver une marge de mémoire. Laisser arrêtés les services non nécessaires à la présentation.
- Livrer code et artefacts demandés, preuves techniques expurgées des secrets, rapport et slides, procédure de démarrage/arrêt, liste des éléments restants. Le niveau de conformité doit être réévalué à partir des résultats réels.

La recette est conclue; le développement attend la validation de l'utilisateur.
