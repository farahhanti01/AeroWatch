$ErrorActionPreference='Stop'
$dc=@('-p','aerowatch-recette')
$sp=@('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog','--packages','io.delta:delta-spark_2.12:3.2.0')
$prefix='sprint1.final'
$tables=[ordered]@{enriched='flights.enriched';alerts='alerts';traffic_windows='traffic.windows';dlq='dlq'}
function Offset($topic){
 $line=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic 2>$null|Select-Object -Last 1
 if($line -notmatch ':0:(\d+)$'){throw "Cannot read end offset $topic"}
 return [long]$Matches[1]
}
function WaitCommitted($table,$topic,[long]$target){
 for($i=0;$i -lt 90;$i++){
  $root="checkpoints/sprint1_final/flink_results/$table"
  $commit=Get-ChildItem "$root/commits" -File -ErrorAction SilentlyContinue | Where-Object {$_.Name -match '^\d+$'} | Sort-Object {[long]$_.Name} -Descending|Select-Object -First 1
  if($commit){
   try{$off=(Get-Content "$root/offsets/$($commit.Name)"|Select-Object -Last 1|ConvertFrom-Json).$topic.'0'
   if([long]$off -ge $target){return [long]$off}}catch{}
  }
  Start-Sleep 3
 }
 throw "Checkpoint $table did not reach $target"
}
function Verify($name){
 $prior=$ErrorActionPreference;$ErrorActionPreference='Continue'
 try{docker compose @dc run --rm --no-deps spark @sp /app/audit/sprint1/evidence/verify_results.py /app/data/delta/test/sprint1_final/flink_results "/app/audit/sprint1/evidence/final/$name.json" 2>&1|Out-File -Encoding UTF8 "audit/sprint1/evidence/final/$name.log";$rc=$LASTEXITCODE}
 finally{$ErrorActionPreference=$prior}
 if($rc -ne 0){throw "Independent verification failed $name"}
 return Get-Content -Raw -Encoding UTF8 "audit/sprint1/evidence/final/$name.json"|ConvertFrom-Json
}
$result=[ordered]@{status='BLOCKED'}
try{
 $beforeOffsets=[ordered]@{}
 foreach($table in $tables.Keys){$topic="$prefix.$($tables[$table])";$beforeOffsets[$table]=Offset $topic;$null=WaitCommitted $table $topic $beforeOffsets[$table]}
 $result.before_offsets=$beforeOffsets
 docker compose @dc stop spark-flink-results
 $a=Verify 'delta_before'
 # Kafka's actual key and value for the alert, from the real Flink sink.
 $keyed=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$prefix.alerts" --partition 0 --offset 0 --max-messages 1 --timeout-ms 10000 --property print.key=true 2>$null|Select-Object -First 1
 $result.kafka_alert_key=($keyed -split "`t",2)[0]
 $message=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$prefix.alerts" --partition 0 --offset 0 --max-messages 1 --timeout-ms 10000 2>$null|Select-Object -First 1
 if(!$message){throw 'No alert to replay'}
 $null=$message|ConvertFrom-Json
 $message|docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$prefix.alerts"
 $after=Offset "$prefix.alerts"
 $result.replayed_alert_end_offset=$after
 docker compose @dc start spark-flink-results
 $result.alert_checkpoint_after=WaitCommitted 'alerts' "$prefix.alerts" $after
 docker compose @dc stop spark-flink-results
 $b=Verify 'delta_after'
 $comparison=@(foreach($table in $tables.Keys){
  [pscustomobject]@{table=$table;before=$a.$table.fingerprint.count;after=$b.$table.fingerprint.count;duplicates=$b.$table.duplicates;same_fingerprint=($a.$table.fingerprint.sum_hash -eq $b.$table.fingerprint.sum_hash);null_ids=$b.$table.null_ids}
 })
 $result.tables=$comparison
 $result.raw_unchanged=($b.opensky_history.count -eq 267520 -and $b.opensky_history.version -eq 1 -and $b.opensky_stream.count -eq 89 -and $b.opensky_stream.version -eq 4)
 $result.status=if($after -eq ($beforeOffsets.alerts+1) -and $result.kafka_alert_key -eq 'a0e001:1767225610:high_speed' -and @($comparison|Where-Object {$_.duplicates -ne 0 -or !$_.same_fingerprint -or $_.before -ne $_.after -or $_.null_ids -ne 0}).Count -eq 0 -and $result.raw_unchanged){'PASS'}else{'FAIL'}
}catch{$result.error=$_.Exception.Message;$result.status='FAIL'}
finally{$result|ConvertTo-Json -Depth 8|Set-Content -Encoding UTF8 audit/sprint1/evidence/final/spark_resume.json;$result|ConvertTo-Json -Depth 8}

