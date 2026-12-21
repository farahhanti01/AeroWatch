"""Generate the final 45-row matrix from its audited baseline and validated changes."""
from collections import Counter
from pathlib import Path
import json

root=Path("audit/sprint2_5")
original=root/"01_CONFORMITE_CDC_EMSI.md"
updates={
"E04":("CONFORME","lakehouse/quality_gate.py, validate_opensky_silver.py, validate_enriched_silver.py","22 attentes partagées pré/post publication et 14 supplémentaires sources; gate avant Delta.","[GE](evidence/quality_gate_run1_summary.json), [fixture](evidence/quality_gate_validation.json)."),
"E05":("CONFORME","lakehouse/build_analytics_cube.py","CUBE, ROLLUP, GROUPING SETS, grouping_mask, exports CSV/JSON et vérification indépendante par cellule.","[Run final](evidence/verification_run2.json), [idempotence](evidence/idempotence_implementation.json); distincts non additifs."),
"E06":("CONFORME","lakehouse/build_historical_motion_features.py, train_historical_motion_kmeans.py","Features historiques géodésiques et mesures estimées dérivées de données réelles; modèle streaming conservé.","[ML](evidence/verification_run2.json)."),
"E07":("CONFORME","train_opensky_kmeans.py, train_historical_motion_kmeans.py","Deux modèles MLlib séparés.","[Run final](evidence/verification_run2.json), [Sprint 2](../sprint2/evidence/mlflow_run3.json)."),
"E08":("CONFORME","lakehouse/train_historical_motion_kmeans.py","Découpage temporel train/validation/test, scaler train, K choisi sur validation, test indépendant.","[ML](evidence/verification_run2.json). Modèle historique et flux évalués séparément; silhouette du petit test flux toujours indisponible."),
"E09":("PARTIEL","airflow/dags/aerowatch_pipeline.py","18 tâches, cube, features historiques, ML et catalogue intégrés; jobs Streaming séparés.","[Run 1](evidence/airflow_implementation_run1_state.json), [Run 2](evidence/airflow_implementation_run2_state.json). Acquisitions de snapshots et démarrage des services continus restent distincts."),
"E10":("CONFORME","lakehouse/train_historical_motion_kmeans.py, train_opensky_kmeans.py","Modèles et preprocessing, métriques et expériences MLflow distinctes.","[ML](evidence/verification_run2.json)."),
"E13":("CONFORME","lakehouse/export_metadata_catalog.py, docs/GOUVERNANCE.md","Catalogue des vraies tables, schéma, volume, version, grain, clés, provenance, qualité, classification, politique, lineage; export JSON.","[Contrôle catalogue](evidence/verification_run2.json). Responsable individuel à confirmer."),
"E14":("PARTIEL","compose.yaml, .env.example, docs/GOUVERNANCE.md","Rotation admin, compte dédié non-superuser, ports loopback, secrets hors Git, rollback préparé.","[Sécurité](evidence/security_rotation.json), [privilèges](evidence/security_resumed_roles.txt), [authentification SCRAM](evidence/security_network_auth_final.json), [CDC](evidence/cdc_security_validation.json). Kafka interne plaintext et authentification services techniques limitée à l'environnement local."),
"E15":("PARTIEL","docs/GOUVERNANCE.md","Analyse RGPD, classification, minimisation, droits et rétention proposés, sources et conditions détaillées.","[Gouvernance](../../docs/GOUVERNANCE.md). Responsable, base juridique/formalités et droit de redistribution restent à confirmer; pas d'attestation administrative fictive."),
"E23":("PARTIEL","docs/GOUVERNANCE.md","Analyse des données potentiellement personnelles et mesures prévues désormais écrites.","[Gouvernance](../../docs/GOUVERNANCE.md). Fiche de proposition officielle initiale non retrouvée."),
"E27":("CONFORME","lakehouse/build_historical_motion_features.py, train_historical_motion_kmeans.py","Corpus historique disponible, modèle complémentaire réellement évalué.","[ML](evidence/verification_run2.json)."),
"E28":("CONFORME","compose.yaml, DAG","Démarrage séquencé et mesures de mémoire sur hôte 16 Go.","[Ressources](evidence/memory_batch_resume.txt), [Run 2](evidence/airflow_implementation_run2_state.json)."),
"E31":("CONFORME","build_opensky_silver.py, build_enriched_silver.py, build_dimensional_gold.py, build_analytics_cube.py","Faits réconciliés et cube multi-grains.","[Non-régression](evidence/idempotence_implementation.json), [Cube](evidence/verification_run2.json)."),
"E34":("CONFORME","ingestion/streaming/archive_cdc.py, compose.yaml","Archive Kafka key/value/headers nullables, opérations, offsets et provenance, checkpoint indépendant et MERGE idempotent.","[Archive initiale](evidence/cdc_validation.json), [post-migration](evidence/cdc_security_validation.json). 27 records disponibles sans perte détectée."),
"E36":("CONFORME","load_reference_weather.py, archive_cdc.py et lecteurs existants","Horodatages d'ingestion ajoutés aux matérialisations météo/aéroports; Kafka/source/ingestion distincts dans CDC.","[horodatage Bronze](evidence/bronze_ingestion_timestamps.json), [CDC](evidence/cdc_security_validation.json). Timestamp source absent pour tombstone, volontairement null."),
"E37":("CONFORME","lakehouse/quality_gate.py et Silver existantes","Validation matérialisée, contraintes sources/enrichissement, quarantaines row-level et candidat bloqué.","[GE](evidence/quality_gate_run1_summary.json), [fixture](evidence/quality_gate_validation.json)."),
"E38":("CONFORME","lakehouse/quality_gate.py, builders Silver, DAG","GE avant publication atomique Delta; préservation de version si échec.","[Fixture](evidence/quality_gate_validation.json), [candidats réels](evidence/quality_gate_run1_summary.json)."),
"E39":("CONFORME","lakehouse/build_analytics_cube.py, build_dimensional_gold.py, historical features","Gold analytique explicite, KPI et deux modèles; exports.","[Vérification finale](evidence/verification_run2.json), [réconciliation](evidence/idempotence_implementation.json)."),
}
rows=[]
for line in original.read_text(encoding="utf-8-sig").splitlines():
    if line.startswith("| E") and line[3:5].isdigit():
        cells=[v.strip() for v in line.strip("|").split(" | ")]
        # Original table has leading and trailing spaces around delimiters.
        ident,requirement,old,source,proof=cells
        new,src,impl,validation=updates.get(ident,(old,source,"Implémentation/audit initial conservés.",proof))
        rows.append((ident,requirement,old,new,src,impl,validation))
assert len(rows)==45
counts=Counter(r[3] for r in rows)
head="# Sprint 2.5 — Matrice EMSI actualisée\n\nRéférence : document officiel [matrice initiale](01_CONFORMITE_CDC_EMSI.md). Comparaison des 45 points; preuves de recette Sprint 2.5 ajoutées. Les exigences encore partielles et prévues restent explicitement signalées.\n\n"
head+=" | ".join(f"{key} = {val}" for key,val in counts.items())+"\n\n"
table="| ID | Exigence | Ancien statut | Nouveau statut | Sources | Implémentation | Test / limite |\n|---|---|---|---|---|---|---|\n"
table+="\n".join("| "+" | ".join(r)+" |" for r in rows)+"\n"
if not (root/"evidence/verification_run2.json").exists():
    head += "**Etat provisoire : run 1 validé, run 2 en cours.**\n\n"
    table = table.replace("verification_run2.json","verification_run1.json").replace("idempotence_implementation.json","bi_implementation_run1.json").replace("airflow_implementation_run2_state.json","airflow_implementation_run1_state.json")
(root/"07_CONFORMITE_EMSI_ACTUALISEE.md").write_text(head+table,encoding="utf-8")
(root/"evidence/conformite_actualisee_counts.json").write_text(json.dumps(counts,ensure_ascii=False,indent=2),encoding="utf-8")
print(counts)
