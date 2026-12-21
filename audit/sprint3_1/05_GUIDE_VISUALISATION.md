# Guide de visualisation
Application locale http://127.0.0.1:3001. Depuis PowerShell :
```powershell
Set-Location C:\Dev\Projects\AeroWatch\web-next
npm.cmd run start
```
Le serveur peut déjà être ouvert. En cas de besoin de reconstruire, npm.cmd run build puis npm.cmd run start. Node et dépendances déjà installés.
- / : Command Center, dernier snapshot explicite, KPI, carte et événements.
- /live : choisir Snapshot Gold ou Live collecteur. Les observations obsolètes ne sont pas affichées en Live. Activer Aéroports, METAR, Densité; recherche ICAO24; clic pour détails. Bouton plein écran et recentrage.
- /replay : date et ICAO24, Lecture/Pause, vitesse ×, timeline, téléchargement GeoJSON. Les lacunes de plus de 15 min coupent les lignes.
- /aircraft : identifiant, profils et enrichissements disponibles.
- /alerts : sélectionner un événement, seuil, CDC lecture seule.
- /weather : région, station, carte, rose des vents, METAR et pagination.
- /analytics : choisir opérateur et masque, filtrer dimensions présentes; cliquer une cellule de densité pour drill-down. Les distincts ne sont pas additionnés.
- /ai : comparer modèles, PCA réelle, histogrammes et profils, MLflow.
- /lakehouse : cliquer couche/table, inspecter schéma et lineage.
- /governance : scorecards et filtre des contrôles en échec.
- /health : sélectionner un service, consulter les sondes et les archives.
## Captures
Chaque dashboard dispose d'une capture desktop et mobile dans evidence/. Les fichiers 01_command.png à 11_pipeline.png correspondent aux onze routes.
## Renouveler les exports après un futur run Gold
Depuis la racine :
```powershell
python web-next/scripts/index_data.py
web-next/.data-venv/Scripts/python.exe web-next/scripts/export_delta.py
web-next/.data-venv/Scripts/python.exe web-next/scripts/export_v2.py
```
Ces scripts lisent les tables et écrivent uniquement les exports ignorés par Git. L'environnement Python isolé contient deltalake, pyarrow, tzdata et NumPy. Aucun besoin de relancer Spark ou les modèles pour consulter aujourd'hui.
