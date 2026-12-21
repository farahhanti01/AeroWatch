# AeroWatch Decision Intelligence — guide Power BI Desktop
Ouvrir le projet local existant depuis PowerShell :
```powershell
Set-Location C:\Dev\Projects\AeroWatch
Start-Process -FilePath 'C:\Program Files\Microsoft Power BI Desktop\bin\PBIDesktop.exe' -ArgumentList ('"' + (Resolve-Path 'powerbi/AeroWatch.pbip').Path + '"')
```
Version installée 2.159.1231.0. Le projet s'ouvre réellement et contient cinq onglets, 13 tables, 18 mesures et 9 relations actives à cardinalité N:1 et propagation simple. Le moteur local a confirmé les relations. Les sources sont désormais 13 fichiers Parquet typés sous data/delta/exports/bi/powerbi_parquet, préparés sans modification Delta à partir des CSV.
Le bouton Accueil > Actualiser a signalé une référence cyclique avec CSV comme avec Parquet. Le moteur local Analysis Services a toutefois traité les 13 tables avec succès via TMSL. Pour reproduire l'actualisation et afficher les onze résultats DAX réels, exécuter depuis la racine, avec le PBIP ouvert :
```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\powerbi\refresh_local_model.ps1
```
Le script identifie le seul modèle AeroWatch ouvert, actualise uniquement le moteur local et écrit les mesures sur la console. Résultats exacts vérifiés dans evidence/powerbi_dax_final.json.
Dans Desktop, essayer Optimiser > Actualiser les visuels et Ctrl+S pour enregistrer. La synchronisation du rendu après actualisation externe reste bloquée lors de la recette; les captures Power BI montrent les cinq pages définies, avec données visuelles vides ou en attente. Le thème sombre est enregistré dans le PBIR et visible. Le thème JSON complémentaire améliore les classes de texte. Aucun PBIX fonctionnel revendiqué.
## Pages
1. Executive Overview : positions, distincts, historique, streaming, alertes, date/source et courbe.
2. Geographic Intelligence : aéroports référencés, couverture, région/pays et tableau.
3. Traffic Analytics et OLAP : masque/source, cellules, courbe horaire. Les mesures de distincts restent non additives.
4. Anomaly Intelligence : alertes, segments notés, score et événements.
5. Weather & Data Quality : météo Silver, couverture, résultats GE et filtres.
## Contrôles
Les totaux indépendants issus du CSV Gold sont 267368 positions, 2349 distincts, 267280 historiques, 88 flux, 58 positions avec météo, 267323 positions avec aéroport proche. Les faits anomalies contiennent 21 alertes Flink et 7 scores. Les rapports METAR (5299) et qualité (36 attentes réussies) sont des tables indépendantes. Ne pas sommer les distincts horaires ou les masques du cube.
Dans la vue Requête DAX, le code de validation est fourni dans powerbi/validation.dax; exécuter pour contrôler les mesures après actualisation. Les mesures DAX et transformations M existent déjà dans model.bim; aucune saisie de code manuelle nécessaire.
Les définitions PBIP/PBIR sont locales. Documentation : https://learn.microsoft.com/power-bi/developer/projects/projects-overview et https://learn.microsoft.com/power-bi/developer/projects/projects-dataset.

## Recette finale
La commande de vérification seule a été exécutée avec succès :
```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\powerbi\refresh_local_model.ps1 -ValidateOnly
```
Les filtres DAX par année et région sont vérifiés sur le moteur (2019 : 267280 positions, 2026 : 88; 32 régions et 21 alertes correspondent aux CSV). Les distincts annuels 2317 et 33 ne se somment pas pour obtenir le distinct global de 2349. Preuves : powerbi_filtered_dax.json et powerbi_dax_final.json. La persistance du cache chargé dans le PBIP n'a pas pu être confirmée; le script de chargement reste nécessaire si le moteur est vide après réouverture.
