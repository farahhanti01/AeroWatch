# Intégration Great Expectations 1.1.0

- Contexte persistant, six suites, définitions de validation et checkpoints natifs. Les 36 règles métier initiales sont partagées entre Spark et la validation locale des snapshots Delta.
- Les Data Docs natifs et leur historique sont conservés sous `data/delta/exports/gx`. Les 12 anciens résultats compacts sont conservés séparément avec leur provenance.
- Le DAG prévoit une actualisation après les validations Silver/enriched. Le script `lakehouse/build_gx_data_docs.py` vérifie la publication et lit les quarantaines.
- Next.js sert le site natif et ses ressources localement, avec un manifeste, six liens, une matrice filtrable, l'historique et les rejets. Les logos officiels GX sont fournis par les ressources locales du site.
- Les rapports existants n'ont pas été régénérés pendant la reprise.
