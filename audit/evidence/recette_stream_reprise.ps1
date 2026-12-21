$ErrorActionPreference='Continue'
$dc=@('-p','aerowatch-recette','-f','compose.yaml','-f','audit/evidence/recette.runtime.yaml')
$sp=@('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog','--conf','spark.sql.session.timeZone=UTC','--packages','io.delta:delta-spark_2.12:3.2.0')
function OffsetEnd {
 $line=(docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic opensky.states.raw | Select-Object -Last 1)
 if($line -match '^opensky.states.raw:0:(\d+)$'){return [long]$Matches[1]}
 throw "Kafka offset unavailable"
}
function Wait-Committed([long]$expected) {
 for($i=0;$i -lt 120;$i++){
  $commit=Get-ChildItem checkpoints/opensky_stream/commits -File -ErrorAction SilentlyContinue | Where-Object {$_.Name -match '^\d+$'} | Sort-Object {[long]$_.Name} -Descending | Select-Object -First 1
  if($commit){
   $lines=Get-Content "checkpoints/opensky_stream/offsets/$($commit.Name)"
   $last=$lines | Select-Object -Last 1
   try{$off=($last | ConvertFrom-Json).'opensky.states.raw'.'0';if([long]$off -ge $expected){return [long]$off}}catch{}
  }
  Start-Sleep 5
 }
 throw "Checkpoint did not catch up to $expected"
}
function Snapshot([string]$name) {
 docker compose @dc run --rm --no-deps spark @sp /app/audit/evidence/verifier_delta.py stream "/app/audit/evidence/$name.json" 2>&1 | Out-File -Encoding UTF8 "audit/evidence/$name.log"
 if($LASTEXITCODE -ne 0){throw "Failed $name"}
 Get-Content -Raw -Encoding UTF8 "audit/evidence/$name.json" | ConvertFrom-Json
}
$result=[ordered]@{status='BLOCKED'}
$t=Get-Date
try {
 $before=OffsetEnd
 $result.kafka_before=$before
 $result.committed_before=Wait-Committed $before
 docker compose @dc stop spark-stream
 $a=Snapshot R04_before
 $result.before_count=$a.count
 $result.before_duplicate_offsets=$a.duplicate_offsets
 docker compose @dc start spark-stream
 $restartAt=[DateTime]::UtcNow.ToString('o')
 $queryStarted=$false
 for($i=0;$i -lt 60;$i++){
  $restartedLogs=docker compose @dc logs --since $restartAt spark-stream
  if($restartedLogs | Select-String 'ResolveWriteToStream|ProcessingTimeExecutor|StreamingQueryManager'){$queryStarted=$true;break}
  Start-Sleep 5
 }
 if(!$queryStarted){throw 'Restarted Spark query did not reach streaming initialization'}
 Start-Sleep 20
 $result.committed_after_restart=Wait-Committed $before
 docker compose @dc stop spark-stream
 $b=Snapshot R04_after_restart
 $result.after_count=$b.count
 $result.same_fingerprint=($a.fingerprint.sum_hash -eq $b.fingerprint.sum_hash -and $a.count -eq $b.count)
 $result.after_duplicate_offsets=$b.duplicate_offsets
 # Replay exactly one already-published observation; no new OpenSky call.
 $message=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw --partition 0 --offset 0 --max-messages 1 --timeout-ms 15000 2>$null | Select-Object -First 1
 if(!$message){throw 'No existing message to replay'}
 $null=$message | ConvertFrom-Json -ErrorAction Stop
 $message | docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.raw
 if($LASTEXITCODE -ne 0){throw 'Replay publish failed'}
 $result.kafka_after_replay=OffsetEnd
 docker compose @dc start spark-stream
 $result.committed_after_replay=Wait-Committed $result.kafka_after_replay
 docker compose @dc stop spark-stream
 $c=Snapshot R04_after_replay
 $result.replayed_count=$c.count
 $result.replayed_duplicate_offsets=$c.duplicate_offsets
 $result.replayed_business_observation=$true
 if($before -eq $a.count -and $result.same_fingerprint -and $a.duplicate_offsets -eq 0 -and $b.duplicate_offsets -eq 0 -and $c.duplicate_offsets -eq 0 -and $c.count -eq ($a.count+1) -and $result.kafka_after_replay -eq ($before+1)){$result.status='PASS'}else{$result.status='FAIL'}
}catch{$result.error=$_.Exception.Message; if($result.before_count){$result.status='FAIL'}}
finally{
 $result.duration_seconds=((Get-Date)-$t).TotalSeconds
 $result | ConvertTo-Json -Depth 5 | Tee-Object audit/evidence/R04_result.json
 docker compose @dc logs --tail=100 spark-stream | Out-File -Encoding UTF8 audit/evidence/R04_stream_tail.log
 docker compose @dc stop spark-stream
}
