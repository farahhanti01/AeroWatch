$ErrorActionPreference='Stop'
$dc=@('-p','aerowatch-recette')
$ev='audit/sprint2/evidence'
$cp=(Get-Content "$ev/flink_checkpoint_before.json" -Raw | ConvertFrom-Json).latest.completed
$local=$cp.external_path.Replace('file:/opt/flink/state/','checkpoints/flink/')
if(!(Test-Path "$local/_metadata")){throw 'Saved production checkpoint missing'}
docker compose @dc start postgres connect flink-jobmanager flink-taskmanager
for($i=0;$i -lt 45;$i++){
 try{if((Invoke-RestMethod http://127.0.0.1:8081/overview).taskmanagers -ge 1){break}}catch{}
 Start-Sleep 2
}
$jobs=(Invoke-RestMethod http://127.0.0.1:8081/jobs/overview).jobs
if(!($jobs|Where-Object state -eq 'RUNNING')){
 docker compose @dc exec -T flink-jobmanager sha256sum /tmp/aerowatch-sprint1.jar | Set-Content -Encoding UTF8 "$ev/restored_jar_hash.txt"
 docker compose @dc exec -T flink-jobmanager flink run -d -s $cp.external_path -c SpeedAlerts /tmp/aerowatch-sprint1.jar | Tee-Object -FilePath "$ev/flink_restore.log"
 if($LASTEXITCODE -ne 0){throw 'Flink restore failed'}
}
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
if(!$ready){throw 'No completed checkpoint after restoration'}
$checkpoints|ConvertTo-Json -Depth 20|Set-Content -Encoding UTF8 "$ev/flink_after_restore.json"
Invoke-RestMethod http://127.0.0.1:8081/jobs/overview|ConvertTo-Json -Depth 12|Set-Content -Encoding UTF8 "$ev/flink_jobs_final.json"
$urls=@('http://127.0.0.1:8081','http://127.0.0.1:8082','http://127.0.0.1:8083/connectors','http://127.0.0.1:5000')
# Record active endpoints without relying on the previous user-facing output.
$interface=@(foreach($url in $urls){try{[pscustomobject]@{url=$url;status=(Invoke-WebRequest -UseBasicParsing $url -TimeoutSec 15).StatusCode}}catch{[pscustomobject]@{url=$url;status=$_.Exception.Message}}})
$interface|ConvertTo-Json|Set-Content -Encoding UTF8 "$ev/interfaces_final.json"
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic 'aviation\..*'|Set-Content -Encoding UTF8 "$ev/offsets_final.txt"
docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic opensky.states.raw|Set-Content -Encoding UTF8 "$ev/raw_offset_final.txt"
docker compose @dc ps -a|Set-Content -Encoding UTF8 "$ev/containers_final.txt"
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' | Tee-Object -FilePath "$ev/memory_final.txt"
