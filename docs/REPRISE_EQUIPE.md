# AeroWatch — Reprise par l’équipe (checkpoint Sprint 3.6)

Branche **mohammed** du dépôt [AeroWatch](https://github.com/farahhanti01/AeroWatch/tree/mohammed). Le commit de base Farah est 3df57ab ; main reste indépendant.

## 1. Accéder à la démonstration

Le dépôt GitHub est public. Les sources, rapports, scripts et preuves agrégées sélectionnées sont publiés. Le Snapshot réel, les identifiants d'aéronefs, les trajectoires, les scores individuels et les captures associées sont fournis dans **AeroWatch_Snapshot_3_6_equipe.zip**, à récupérer auprès du collègue par un canal privé autorisé. Aucun secret, volume Docker, cache Python/Node ou checkpoint n'est inclus. Le zip comporte un manifeste SHA-256 contrôlé par le script de restauration.

Prérequis : Windows 11, Git, Node.js/npm compatible Next.js 16 (recommandation Node 22 LTS), Python 3.11. PowerShell. Docker Desktop/WSL2 est facultatif pour le Snapshot.

Dans un terminal PowerShell (choisir ce chemin pour que les définitions Power BI existantes trouvent également leurs fichiers) :

```powershell
git clone --single-branch --branch mohammed https://github.com/farahhanti01/AeroWatch.git C:\Dev\Projects\AeroWatch
Set-Location C:\Dev\Projects\AeroWatch
git status --short --branch

# Le ZIP est fourni séparément par l'équipe. Indiquer son emplacement.
$archive = Read-Host 'Chemin complet du fichier AeroWatch_Snapshot_3_6_equipe.zip'
py -3.11 scripts/checkpoint_snapshot.py verify $archive
py -3.11 scripts/checkpoint_snapshot.py restore $archive

py -3.11 -m venv web-next\.data-venv
& .\web-next\.data-venv\Scripts\python.exe -m pip install -r web-next\scripts\requirements-v2.txt -r web-next\scripts\requirements-analytics.txt
Set-Location web-next
npm.cmd ci
npm.cmd run build
npm.cmd run start
```

Ouvrir http://127.0.0.1:3001 dans Edge. Le serveur écoute sur loopback. Docker peut rester arrêté. Les Data Docs GX sont déjà générés et servis localement.

| Interface | URL |
|---|---|
| Command Center | http://127.0.0.1:3001/ |
| Radar historique | http://127.0.0.1:3001/live?geoSource=historique |
| Replay / Aircraft | http://127.0.0.1:3001/replay / http://127.0.0.1:3001/aircraft |
| Alerts / Weather | http://127.0.0.1:3001/alerts / http://127.0.0.1:3001/weather |
| Analytics Studio / densité | http://127.0.0.1:3001/analytics?tab=studio&preset=0 / http://127.0.0.1:3001/analytics?tab=geo |
| AI Lab | http://127.0.0.1:3001/ai |
| Lakehouse / Quality / GX | http://127.0.0.1:3001/lakehouse / http://127.0.0.1:3001/governance / http://127.0.0.1:3001/gx/index.html |
| Pipeline Observatory | http://127.0.0.1:3001/health |

Pour l'analyse Power BI Desktop locale (préparation existante, recette finale à terminer), ouvrir `powerbi/AeroWatch.pbip` après restauration. Les Parquet BI sont sous `data/delta/exports/bi/powerbi_parquet`. Si le projet est placé ailleurs que C:\Dev\Projects\AeroWatch, adapter les chemins de source du modèle. Voir [guide Power BI](../audit/sprint3/04_GUIDE_POWER_BI.md). Le Sprint 4 reste obligatoire.

## 2. Architecture et état technique

- **Lambda/Medallion** : historique + positions OpenSky → Kafka/Spark Structured Streaming → Delta Bronze ; PostgreSQL/Debezium CDC → Kafka ; Flink fenêtres/alertes → Kafka → Spark → Delta. Silver applique les règles de qualité et les enrichissements METAR/aéroports. Gold réconcilie Batch/Streaming, modèle dimensionnel et CUBE/ROLLUP/GROUPING SETS Spark SQL.
- **ML** : deux modèles Spark MLlib K-means (historique 2019 et streaming 2026), StandardScaler et centres sauvegardés MLflow ; API Python/DuckDB en lecture seule pour explication, simulation et analyses locales.
- **Orchestration/monitoring** : Airflow, Prometheus et Grafana. Interface opérationnelle Next.js/TypeScript/Tailwind/Leaflet/Recharts ; Power BI Desktop pour la décision. Microsoft Fabric exclu.
- **Sprint 3.6** : 11 dashboards, navigation contextuelle, Data Docs GX 1.1.0, Studio analytique DuckDB, densité géographique et AI Lab explicable. Gold : 267 368 observations, 2 349 appareils distincts, 21 alertes Flink, 49 275 scores ML réconciliés. Ces valeurs représentent le Snapshot validé, non une acquisition actuelle.

`ingestion/` (Batch/Streaming), `flink/` (Java/Maven), `lakehouse/` (Delta, qualité, Gold, ML), `airflow/` (DAG), `monitoring/`, `web-next/` (interface/API et tests), `powerbi/` (PBIP), `audit/` (recettes et preuves). Les exports, modèles et archives MLflow restaurés sont dans data/delta/exports, data/raw/sprint2/models, data/raw/sprint25/models et data/mlflow. Les preuves complètes de visualisation réservées à l'équipe sont restaurées sous audit/.../evidence.

## 3. Infrastructure Big Data Docker (clone séparé)

Pour conserver le Snapshot de démonstration, utiliser un second clone propre. Démarrage de l'infrastructure, sans déclencher une nouvelle ingestion ni réentraîner :

```powershell
git clone --single-branch --branch mohammed https://github.com/farahhanti01/AeroWatch.git C:\Dev\Projects\AeroWatch-infra
Set-Location C:\Dev\Projects\AeroWatch-infra
# Démarrer Docker Desktop (moteur Linux WSL2) avant les commandes suivantes.
docker version
wsl -l -v

# Générer des secrets propres à cette installation neuve, jamais affichés.
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = New-Object byte[] 24
$rng.GetBytes($bytes)
$admin = [BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant()
$rng.GetBytes($bytes)
$cdc = [BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant()
$rng.Dispose()
@("AEROWATCH_POSTGRES_PASSWORD=$admin","AEROWATCH_CDC_PASSWORD=$cdc") | Set-Content -Encoding ascii .env
Remove-Variable admin,cdc,bytes

docker compose -p aerowatch-infra config --services
docker compose -p aerowatch-infra up -d --build kafka postgres connect flink-jobmanager flink-taskmanager airflow prometheus grafana
docker compose -p aerowatch-infra ps
```

Interfaces : Airflow 8082, Flink 8081, Connect 8083, Prometheus 9090, Grafana 3000, toutes sur localhost. L'authentification Airflow/Grafana se configure localement. Le DAG manuel, sans planification automatique par défaut, prépare les tables à partir des entrées autorisées. Le démarrage des seuls services ne configure pas le connecteur CDC ni le job Flink. Pour reproduire les scénarios d'exécution, suivre les guides de recette [Sprint 1](../audit/sprint1/03_GUIDE_VISUALISATION.md), [Sprint 2.5](../audit/sprint2_5/06_GUIDE_VISUALISATION.md) et le [guide Farah](../Guide_reprise_AeroWatch.md), en remplaçant le nom de projet Compose par aerowatch-infra. Utiliser le rôle CDC dédié aerowatch_cdc (REPLICATION + SELECT), jamais les anciens identifiants historiques. Les scripts de rotation documentent la migration d'un environnement existant, ils ne sont pas une initialisation neuve. Construire le JAR avec Maven/Java 17 à partir des sources, les anciens binaires versionnés ne constituent pas la version de démonstration.

```powershell
docker run --rm --mount "type=bind,source=$($PWD.Path),target=/workspace" -w /workspace/flink maven:3.9-eclipse-temurin-17 mvn -B package
docker compose -p aerowatch-infra cp ./flink/target/speed-alerts-1.0.jar flink-jobmanager:/tmp/speed-alerts.jar
# Soumettre seulement après création des topics/règles selon le guide.
# docker compose -p aerowatch-infra exec -T flink-jobmanager flink run -d -c SpeedAlerts /tmp/speed-alerts.jar
```

Ne pas démarrer le collecteur/OpenSky ni rejouer des jobs Batch/ML pour la simple démo Snapshot. Les données brutes et checkpoints Docker ne sont pas livrés dans le zip ; pour une infra complète, utiliser les entrées autorisées (CSV historique existant, acquisition OpenSky/METAR/OurAirports selon leurs conditions) et les scripts/DAG du dépôt. Les exports hors ligne reproduisent l'état déjà validé, sans rejouer les flux.

## 4. Rapport et limitations

- [État initial et audits](../audit/00_ETAT_INITIAL.md), [matrice CDC](../audit/04_MATRICE_CONFORMITE_CDC.md), [architecture cible](../audit/08_ARCHITECTURE_CIBLE_VALIDEE.md), [conformité EMSI](../audit/sprint2_5/07_CONFORMITE_EMSI_ACTUALISEE.md).
- [Analytics](../audit/sprint3_4/RAPPORT_VALIDATION.md), [géospatial](../audit/sprint3_5/RAPPORT_VALIDATION.md), [AI explicable](../audit/sprint3_6/RAPPORT_VALIDATION.md).
- Le dépôt public ne contient que les preuves compatibles avec la diffusion publique ; récupérer les preuves individuelles/fichiers référencés absents avec le ZIP équipe. Certaines preuves brutes ou de sécurité restent chez l'auteur.
- Historique 2019 et streaming 2026 distincts ; vitesse/altitude historique observée indisponible, test ML streaming 7 segments, silhouette indisponible, Live indisponible sans ingestion. Les alertes et atypies ne sont pas des diagnostics aéronautiques. Power BI à finaliser ; exécution Airflow GX réelle reportée.
- Restants : Sprint 3.7 Catalogue/Preview/Lineage, Sprint 3.8 Copilot local (conditionnel), Sprint 4 Power BI, Sprint 5 validation finale/déploiement.

Pour tester le frontend : `npm.cmd run typecheck`, `npm.cmd run lint`, `npm.cmd run build` dans web-next. Les scripts `test-sprint36-regression.mjs`, `test-ml-browser.mjs` et `test-ml-independent.py` constituent la dernière recette (Edge installé, serveur actif). Les preuves existantes permettent de rédiger le rapport sans réexécuter les pipelines.
