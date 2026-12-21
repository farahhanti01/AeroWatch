$ErrorActionPreference='Continue'
$dc=@('-p','aerowatch-recette')
$ev='audit/sprint2_5/evidence'
docker compose @dc start postgres connect flink-jobmanager flink-taskmanager
for($i=0;$i -lt 45;$i++){
 try{$s=Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/status
 if($s.connector.state -eq 'RUNNING' -and $s.tasks[0].state -eq 'RUNNING'){break}}catch{}
 Start-Sleep 2
}
if($s.connector.state -ne 'RUNNING' -or $s.tasks[0].state -ne 'RUNNING'){throw 'Connect failed readiness'}
$s|ConvertTo-Json -Depth 8|Set-Content -Encoding UTF8 "$ev/connect_final.json"
# Confirm the previous admin password is no longer accepted; do not emit the credential or error.
$var='AEROWATCH_PREVIOUS_POSTGRES_PASSWORD'
$line=Get-Content .env|Where-Object {$_ -like "$var=*"}|Select-Object -Last 1
if($line){
 $old=$line.Substring($var.Length+1)
 $null=$old|docker compose @dc exec -T postgres sh -c 'read -r PGPASSWORD; export PGPASSWORD; psql -h 127.0.0.1 -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c "SELECT current_user"' 2>&1
 $revoked=$LASTEXITCODE -ne 0
 [ordered]@{previous_admin_password_rejected=$revoked}|ConvertTo-Json|Set-Content -Encoding UTF8 "$ev/old_admin_revocation.json"
}
docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT pubname,schemaname,tablename FROM pg_publication_tables; SELECT slot_name,active FROM pg_replication_slots; SELECT has_table_privilege('aerowatch_cdc','public.alert_rules','SELECT') AS can_read,has_table_privilege('aerowatch_cdc','public.alert_rules','UPDATE') AS can_update;" | Set-Content -Encoding UTF8 "$ev/pg_final.txt"
$cp=(Get-Content "$ev/flink_checkpoint_after_security.json" -Raw|ConvertFrom-Json).latest.completed
$local=$cp.external_path.Replace('file:/opt/flink/state/','checkpoints/flink/')
if(!(Test-Path "$local/_metadata")){throw 'Saved checkpoint missing'}
for($i=0;$i -lt 45;$i++){try{if((Invoke-RestMethod http://127.0.0.1:8081/overview).taskmanagers -ge 1){break}}catch{};Start-Sleep 2}
$jobs=(Invoke-RestMethod http://127.0.0.1:8081/jobs/overview).jobs
if(!($jobs|Where-Object state -eq RUNNING)){
 docker compose @dc exec -T flink-jobmanager sha256sum /tmp/aerowatch-sprint1.jar | Set-Content -Encoding UTF8 "$ev/final_jar_hash.txt"
 docker compose @dc exec -T flink-jobmanager flink run -d -s $cp.external_path -c SpeedAlerts /tmp/aerowatch-sprint1.jar | Tee-Object -FilePath "$ev/flink_final_restore.log"
 if($LASTEXITCODE -ne 0){throw 'Flink restore failed'}
}
docker compose @dc -f compose.yaml -f audit/sprint2_5/evidence/runtime.yaml up -d --no-deps spark-cdc-archive
if($LASTEXITCODE -ne 0){throw 'CDC service startup failed'}
Start-Sleep 20
docker compose @dc start spark-flink-results
docker start aerowatch-recette-mlflow-ui
$ready=$false
for($i=0;$i -lt 45;$i++){
 try{
  $job=(Invoke-RestMethod http://127.0.0.1:8081/jobs/overview).jobs|Where-Object state -eq RUNNING|Select-Object -First 1
  if($job){
   $checkpoints=Invoke-RestMethod "http://127.0.0.1:8081/jobs/$($job.jid)/checkpoints"
   if($checkpoints.latest.completed){$ready=$true;break}
  }
 }catch{}
 Start-Sleep 2
}
if(!$ready){throw 'No completed checkpoint after final restore'}
$checkpoints|ConvertTo-Json -Depth 20|Set-Content -Encoding UTF8 "$ev/flink_final_checkpoints.json"
Invoke-RestMethod http://127.0.0.1:8081/jobs/overview|ConvertTo-Json -Depth 12|Set-Content -Encoding UTF8 "$ev/flink_final_jobs.json"
$urls=@('http://127.0.0.1:8081','http://127.0.0.1:8082','http://127.0.0.1:8083/connectors','http://127.0.0.1:5000')
$interface=@(foreach($url in $urls){try{[pscustomobject]@{url=$url;status=(Invoke-WebRequest -UseBasicParsing $url -TimeoutSec 15).StatusCode}}catch{[pscustomobject]@{url=$url;status=$_.Exception.Message}}})
$interface|ConvertTo-Json|Set-Content -Encoding UTF8 "$ev/interfaces_implementation_final.json"
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic 'aviation\..*'|Set-Content -Encoding UTF8 "$ev/offsets_final.txt"
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic opensky.states.raw|Set-Content -Encoding UTF8 "$ev/raw_offset_final.txt"
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic aerowatch.public.alert_rules|Set-Content -Encoding UTF8 "$ev/cdc_offset_final.txt"
Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/offsets|ConvertTo-Json -Depth 15|Set-Content -Encoding UTF8 "$ev/connect_offsets_final.json"
docker compose @dc ps -a|Set-Content -Encoding UTF8 "$ev/containers_implementation_final.txt"
docker compose @dc logs --tail 30 spark-cdc-archive|Set-Content -Encoding UTF8 "$ev/cdc_continuous_final.log"
docker compose @dc logs --tail 30 spark-flink-results|Set-Content -Encoding UTF8 "$ev/results_continuous_final.log"
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}'|Tee-Object -FilePath "$ev/memory_implementation_final.txt"
