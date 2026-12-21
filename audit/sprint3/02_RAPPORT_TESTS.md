# Sprint 3 — Rapport de tests
| Scénario | Statut | Preuve |
|---|---|---|
| npm install | PASS | package-lock.json et installation précédente |
| TypeScript | PASS | tsc --noEmit |
| Lint | PASS | 0 erreur, 0 avertissement |
| Build production | PASS | Next.js 16.5.3 |
| Overview, Live Traffic, Flight Replay, Aircraft Details | PASS | browser_tests.json et 4 captures |
| Alerts, Weather, Analytics, AI, Governance, Health | PASS | browser_tests.json, 6 captures |
| Carte locale et sélection, replay Play/Pause/timeline | PASS | browser_tests.json |
| Responsive | PASS | mobile.png (390×844) |
| API, données et fraîcheur | PASS | browser_before_map_retest.json, snapshot horodaté |
| Gold / distincts / OLAP | PASS | independent_validation.json (267368 clés uniques, 2349 appareils, 8/4/4 masques exacts) |
| Relations référentielles CSV | PASS | independent_validation.json |
| Scan secrets client/source/projet | PASS | 94 fichiers, 0 correspondance textuelle |
| Streaming arrêté | PASS | Docker daemon indisponible, pages consultables |
| PBIP ouverture et cinq onglets | PASS | powerbi_ui.json, UI automation |
| Neuf relations moteur Power BI | PASS | powerbi_relationships.json |
| Chargement Parquet natif et DAX réel | PASS | powerbi_dax_final.json : 11 mesures exactes |
| Actualiser via interface Desktop | FAIL | référence cyclique, contournement moteur natif PASS |
| Synchronisation visuelle Desktop / cache | BLOCKED | moteur exact, visuels vides ou chargement permanent malgré Actualiser les visuels; sauvegarde cache non confirmée |
| Recherche, filtres, tooltip, pagination METAR, catalogue, ML et navigation mobile | PASS | interactions.json, 7/7 |


## Mesures mémoire (18:57 UTC)
Windows 15,23 Gio visibles, 2,90 Gio libres. Next.js (2 processus node) ~165 Mio ; Power BI Desktop ~240 Mio plus msmdsrv ~197 Mio au relevé. Docker Desktop arrêté : consommation Docker non mesurable en régime actif, aucune relance nécessaire. memory_final.json.


## Contrôles Power BI complémentaires

| Scénario | Statut | Preuve |
|---|---|---|
| Filtres DAX temporels et géographiques | PASS | powerbi_filtered_dax.json : 2019/2026 = 267280/88, 32 régions exactes, 21 alertes |
| Commande native livrée -ValidateOnly | PASS | 11 mesures identiques à powerbi_dax_final.json |
| Persistance cache Power BI | BLOCKED | Desktop ne confirme pas Ctrl+S; backup natif impossible en mode sans disque |

## Verdict
Next.js : PASS 10/10 pages, 7/7 interactions, API 15 réponses 200 et deux rejets attendus 400/404. Power BI : ouverture, thème enregistré, import natif, modèle et DAX PASS. Le bouton d'actualisation Desktop reste FAIL (référence cyclique); rendu des cinq pages et persistance des données BLOCKED. Le projet est préparé et les mesures réelles sont vérifiées; la restitution graphique complète ne peut pas être déclarée validée. Une capture globale créée par erreur a été supprimée car l'éditeur .env était visible; les preuves Power BI restantes capturent uniquement la fenêtre ciblée. Scan textuel final sans correspondance. Aucune rotation de secrets dans ce sprint.


## Dashboard autonome validé au 19 décembre 20:10 UTC
Le projet distinct powerbi/dashboard_snapshot/AeroWatch Dashboard.pbip s'ouvre et affiche des données réelles agrégées, sans le problème Power Query du modèle complet. Actualisation native réussie, sept mesures DAX exactes, deux graphiques visibles. Voir evidence/powerbi_dashboard_snapshot.png et evidence/powerbi_dashboard_snapshot_dax.json. Le modèle complet conserve la réserve de restitution.
