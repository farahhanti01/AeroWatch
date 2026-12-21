# Controlled test namespace. Do not run against the production raw topic.
$ErrorActionPreference='Stop'
$dc=@('-p','aerowatch-recette')
$prefix='sprint1.final'
$rawTopic="$prefix.raw"
$base=1767225600L
$results=[ordered]@{status='BLOCKED';origin='controlled_test';base_epoch=$base}
function Log($message){$line=([DateTime]::UtcNow.ToString('o')+' '+$message);$line|Add-Content -Encoding UTF8 audit/sprint1/evidence/final/integration.log;Write-Host $line}
function GetJob { (Invoke-RestMethod http://127.0.0.1:8081/jobs/overview).jobs | Where-Object state -eq 'RUNNING' | Select-Object -First 1 }
function AssertJob($id){if(@((Invoke-RestMethod http://127.0.0.1:8081/jobs/overview).jobs|Where-Object {$_.jid -eq $id -and $_.state -eq 'RUNNING'}).Count -ne 1){throw "Job $id not RUNNING"}}
function WaitLog($pattern,$since,$id){
 for($i=0;$i -lt 60;$i++){
  AssertJob $id
  $match=docker compose @dc logs --since $since flink-taskmanager 2>$null|Select-String -SimpleMatch $pattern|Select-Object -Last 1
  if($match){Log $match.Line;return}
  Start-Sleep 1
 }
 throw "Missing log: $pattern"
}
function UpdateRule($sql){
 $at=[DateTime]::UtcNow.ToString('o')
 docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c $sql | Out-Null
 if($LASTEXITCODE -ne 0){throw 'PostgreSQL command failed'}
 return $at
}
function Payload($id,[long]$second,[double]$speed){
 $state=@($id,'TEST','Fixture',$second,$null,-6.1,33.2,1000,$false,$speed,90,$null,$null,$null,$false,0)
 return (@{time=$second;state=$state}|ConvertTo-Json -Depth 5 -Compress)
}
function Publish([string]$payload){
 $payload | docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $rawTopic | Out-Null
 if($LASTEXITCODE -ne 0){throw 'Kafka producer failed'}
}
function SendAndWait($id,$second,$speed,$decision,$threshold,$jobId){
 $at=[DateTime]::UtcNow.ToString('o')
 Publish (Payload $id $second $speed)
 WaitLog "$decision | avion=$id | vitesse=$($speed.ToString('0.0',[cultureinfo]::InvariantCulture)) | seuil=$threshold" $at $jobId
}
function DedupMetric($jobId,$metric){
 $job=Invoke-RestMethod "http://127.0.0.1:8081/jobs/$jobId"
 $vertex=$job.vertices | Where-Object {$_.name -like '*Deduplicate and route late observations*'}|Select-Object -First 1
 if(!$vertex){throw 'Dedup vertex missing'}
 $endpoint="http://127.0.0.1:8081/jobs/$jobId/vertices/$($vertex.id)/subtasks/0/metrics"
 for($i=0;$i -lt 30;$i++){
  $metricId=(Invoke-RestMethod $endpoint)|Where-Object {$_.id -like "*$metric"}|Select-Object -First 1
  if($metricId){$v=(Invoke-RestMethod ($endpoint+'?get='+[uri]::EscapeDataString($metricId.id)))|Select-Object -First 1;if($null -ne $v.value){return [long]$v.value}}
  Start-Sleep 2
 }
 throw "Missing metric $metric"
}
function Offsets($topic){
 $line=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic 2>$null|Select-Object -Last 1
 if($line -notmatch ':0:(\d+)$'){throw "offset unavailable $topic"}
 return [long]$Matches[1]
}
function ReadTopic($topic){
 $end=Offsets $topic
 if($end -eq 0){return}
 $previous=$ErrorActionPreference;$ErrorActionPreference='Continue'
 try{$lines=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic $topic --partition 0 --offset 0 --max-messages $end --timeout-ms 10000 2>$null}
 finally{$ErrorActionPreference=$previous}
 foreach($line in $lines){try{$line|ConvertFrom-Json -ErrorAction Stop}catch{}}
}
try{
 $job=GetJob
 if(!$job){throw 'No RUNNING Flink job'}
 $id=$job.jid;$results.job_id=$id
 if((Offsets $rawTopic) -ne 0){throw 'Controlled input topic is not empty; preserve existing data and use a fresh namespace'}
 $at=UpdateRule "UPDATE public.alert_rules SET threshold_mps=220 WHERE rule_id='high_speed';"
 WaitLog 'REGLE ACTIVE : 220.0 m/s' $at $id
 SendAndWait 'a0e001' ($base+10) 230 'ALERT' '220.0' $id
 Publish (Payload 'a0e001' ($base+10) 230)
 $at=UpdateRule "UPDATE public.alert_rules SET threshold_mps=250 WHERE rule_id='high_speed';"
 WaitLog 'REGLE ACTIVE : 250.0 m/s' $at $id
 SendAndWait 'a0e001' ($base+20) 230 'OK' '250.0' $id
 $at=UpdateRule "DELETE FROM public.alert_rules WHERE rule_id='high_speed';"
 WaitLog 'REGLE SUPPRIMEE : high_speed' $at $id
 Start-Sleep 3
 SendAndWait 'a0e001' ($base+30) 230 'RULE_UNAVAILABLE' 'null' $id
 AssertJob $id
 $results.cdc_delete_same_job_running=$true
 $at=UpdateRule "INSERT INTO public.alert_rules VALUES ('high_speed',250) ON CONFLICT (rule_id) DO UPDATE SET threshold_mps=excluded.threshold_mps;"
 WaitLog 'REGLE ACTIVE : 250.0 m/s' $at $id
 SendAndWait 'a0e001' ($base+40) 230 'OK' '250.0' $id
 SendAndWait 'a0e001' ($base+50) 230 'OK' '250.0' $id
 Start-Sleep 2
 SendAndWait 'a0e002' ($base+47) 210 'OK' '250.0' $id
 $results.in_order_and_bounded_out_of_order=$true
 $previous=(Invoke-RestMethod "http://127.0.0.1:8081/jobs/$id/checkpoints").latest.completed.id
 $completed=$null
 for($i=0;$i -lt 90;$i++){
   AssertJob $id
   $completed=(Invoke-RestMethod "http://127.0.0.1:8081/jobs/$id/checkpoints").latest.completed
   if($completed -and $completed.id -gt $previous -and $completed.external_path){break}
   Start-Sleep 2
 }
 if(!$completed.external_path -or $completed.id -le $previous){throw 'No new completed checkpoint'}
 $results.checkpoint_id=$completed.id
 $results.checkpoint_path=$completed.external_path
 Log "Checkpoint $($completed.id) : $($completed.external_path)"
 docker compose @dc exec -T flink-jobmanager flink cancel -m flink-jobmanager:8081 $id|Out-Null
 if($LASTEXITCODE -ne 0){throw 'Cancel failed'}
 docker compose @dc exec -T flink-jobmanager flink run -d -m flink-jobmanager:8081 -s $completed.external_path -c SpeedAlerts /tmp/speed-alerts-sprint1.jar | Tee-Object audit/sprint1/evidence/final/flink_restore_submit.txt
 if($LASTEXITCODE -ne 0){throw 'Restore submit failed'}
 $newJob=$null
 for($i=0;$i -lt 60;$i++){
  $newJob=GetJob
  if($newJob -and $newJob.jid -ne $id){break}
  Start-Sleep 2
 }
 if(!$newJob -or $newJob.jid -eq $id){throw 'Restored job not RUNNING'}
 $newId=$newJob.jid;$results.restored_job_id=$newId
 Start-Sleep 4
 # Duplicate whose keyed state is still retained at the checkpoint watermark.
 Publish (Payload 'a0e001' ($base+10) 230)
 Publish (Payload 'a0e001' ($base+50) 230)
 Start-Sleep 2
 $results.duplicate_keys_after_restore = DedupMetric $newId 'aerowatch_duplicate_keys'
 SendAndWait 'a0e001' ($base+3665) 200 'OK' '250.0' $newId
 Start-Sleep 3
 Publish (Payload 'a0e003' ($base+12) 200)
 Publish '{broken'
 Start-Sleep 4
 # Advance event time immediately before and after the first key's 24-hour expiry.
 SendAndWait 'a0e004' ($base+86414) 200 'OK' '250.0' $newId
 Start-Sleep 3
 $results.expired_before_24h=DedupMetric $newId 'aerowatch_expired_keys'
 SendAndWait 'a0e004' ($base+86416) 200 'OK' '250.0' $newId
 for($i=0;$i -lt 15;$i++){Start-Sleep 2;$results.expired_after_24h=DedupMetric $newId 'aerowatch_expired_keys';if($results.expired_after_24h -ge 1){break}}
 Log "Expired keys before crossing: $($results.expired_before_24h), after crossing: $($results.expired_after_24h)"
 # Keep this namespace entirely synthetic. Real raw replay is verified separately.
 Start-Sleep 12
 AssertJob $newId
 $enriched=@(ReadTopic "$prefix.flights.enriched")
 $alerts=@(ReadTopic "$prefix.alerts")
 $windows=@(ReadTopic "$prefix.traffic.windows")
 $dlq=@(ReadTopic "$prefix.dlq")
 $fixture=@($enriched|Where-Object {$_.icao24 -in 'a0e001','a0e002' -and $_.position_time -ge $base -and $_.position_time -le ($base+3665)})
 $testAlerts=@($alerts|Where-Object {$_.observation_id -eq "a0e001:$($base+10)"})
 $firstWindows=@($windows|Where-Object {$_.window_start_ms -eq ($base*1000) -and $_.zone -eq '33:-7'})
 $results.kafka_counts=[ordered]@{enriched=$enriched.Count;alerts=$alerts.Count;windows=$windows.Count;dlq=$dlq.Count}
 $results.fixture_enriched=@($fixture|Select-Object event_id,position_time,decision,threshold_mps,source_partition,source_offset)
 $results.fixture_alerts=@($testAlerts|Select-Object event_id,decision,threshold_mps,source_offset)
 $results.first_windows=@($firstWindows|Select-Object event_id,window_minutes,window_start_ms,window_end_ms,position_count,distinct_aircraft,speed_count,average_speed_mps)
 $results.dlq_reasons=@($dlq|Select-Object event_id,reason,source_offset)
 $results.checks=[ordered]@{
  threshold_220=(@($fixture|Where-Object {$_.position_time -eq ($base+10) -and $_.decision -eq 'ALERT'}).Count -eq 1 -and $testAlerts.Count -eq 1)
  threshold_250=(@($fixture|Where-Object {$_.position_time -eq ($base+20) -and $_.decision -eq 'OK'}).Count -eq 1)
  deleted_rule=(@($fixture|Where-Object {$_.position_time -eq ($base+30) -and $_.decision -eq 'RULE_UNAVAILABLE'}).Count -eq 1)
  restored_rule=(@($fixture|Where-Object {$_.position_time -eq ($base+3665) -and $_.decision -eq 'OK'}).Count -eq 1)
  dedup=($fixture.Count -eq 7 -and @($fixture|Group-Object event_id|Where-Object Count -gt 1).Count -eq 0)
  retained_after_restore=($results.duplicate_keys_after_restore -ge 2)
  expiry_24h=($results.expired_before_24h -eq 0 -and $results.expired_after_24h -eq 1)
  bounded_out_of_order=(@($fixture|Where-Object {$_.position_time -eq ($base+47)}).Count -eq 1)
  windows=($firstWindows.Count -eq 3 -and (@($firstWindows|Where-Object {$_.position_count -eq 6 -and $_.distinct_aircraft -eq 2 -and $_.speed_count -eq 6 -and [Math]::Abs($_.average_speed_mps-(1360.0/6)) -lt 0.00001}).Count -eq 3))
  late_dlq=(@($dlq|Where-Object reason -eq 'LATE_EVENT').Count -ge 1)
  invalid_dlq=(@($dlq|Where-Object reason -eq 'INVALID_JSON').Count -ge 1)
 }
 $results.status=if(@($results.checks.Values|Where-Object {$_ -ne $true}).Count -eq 0){'PASS'}else{'FAIL'}
}catch{
 $results.error=$_.Exception.Message
 $results.status='FAIL'
 Log $results.error
}finally{
 # Restore the original local development rule if a test stopped early.
 docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -c "INSERT INTO public.alert_rules VALUES ('high_speed',250) ON CONFLICT (rule_id) DO UPDATE SET threshold_mps=excluded.threshold_mps;"|Out-Null
 $results|ConvertTo-Json -Depth 9|Set-Content -Encoding UTF8 audit/sprint1/evidence/final/flink_integration.json
 $results|ConvertTo-Json -Depth 9
}

