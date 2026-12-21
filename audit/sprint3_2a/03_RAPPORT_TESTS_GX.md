# Recette ciblée — Sprint 3.2A

| Contrôle | Statut | Résultat |
|---|---|---|
| Six validations natives GX (preuves conservées) | PASS | 36 réussites, 0 échec |
| Quarantaine METAR | PASS | 19 latitudes invalides (18 à -99,99 et 1 à -99,999) |
| Test négatif isolé antérieur | PASS | Latitude 95 rejetée |
| Microsoft Edge, index et six rapports natifs | PASS | 7 scénarios, statistiques concordantes et liens vers suites |
| Dashboard Quality, filtres, historique, responsive | PASS | 6 liens, 18 résultats conservés, 36 contrôles et 19 rejets |
| Ressources locales en Snapshot | PASS | 0 erreur navigateur, 0 HTTP en échec, 0 requête externe |
| Actualisation GX en simulation | PASS | build_data_docs(dry_run=True), 13 HTML identiques avant/après |
| Syntaxe Python et DAG | PASS | py_compile |
| Lint, TypeScript, build | PASS | Résultats acquis avant reprise |
| Exécution réelle de la tâche Airflow | BLOCKED | Docker arrêté, aucun pipeline relancé |

Preuves dans `evidence/` : browser_gx.json (8 scénarios PASS), refresh_dry_run.json, gx_validation_proof.json, negative_validation.json, captures Edge des six rapports, index, dashboard desktop et mobile. La fermeture de la présentation native GX et le remplacement du logo CDN invalide par le logo fourni par GX ont permis de finaliser la recette navigateur. Les autres dashboards n'ont pas été modifiés pendant la reprise.
