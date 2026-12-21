# Guide de visualisation locale
Depuis PowerShell :
```powershell
Set-Location C:\Dev\Projects\AeroWatch\web-next
npm.cmd run start
```
Ouvrir http://127.0.0.1:3001/ dans Edge. 
- / : KPI et carte; /live : recherche ICAO24/callsign, clic sur marqueur ou liste; /replay : date, appareil et lecture; /aircraft : ICAO24 et historique.
- /alerts : alertes Flink, seuil archivé, CDC; /weather : METAR et couverture; /analytics : sélectionner opérateur, masque et filtres; /ai : deux modèles et MLflow; /governance : couche, table et dictionnaire; /health : état HTTP et fraîcheur.
- Les données sont les exports disponibles; dernière position flux 2026-12-17 22:58:16 UTC, datée explicitement.
- Captures desktop et mobile dans evidence/.
- Si les exports Gold sont renouvelés et les données historiques à re-indexer : depuis la racine, python web-next/scripts/index_data.py puis web-next/.data-venv/Scripts/python.exe web-next/scripts/export_delta.py. Ces commandes ne modifient aucune table Delta.
- Pour reconstruire : npm.cmd run build puis npm.cmd run start. Les dépendances sont déjà installées sur cette machine; pour une installation propre, npm.cmd ci.
