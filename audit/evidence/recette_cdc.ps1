# Runtime CDC recipe for the isolated Compose project only.
$ErrorActionPreference='Continue'
$dc=@('-p','aerowatch-recette')
function Log($message) {
 $line=([DateTime]::UtcNow.ToString('o')+' '+$message)
 $line | Tee-Object -Append audit/evidence/R05_cdc.log
}
function Wait-Local($url) {
 for($i=0;$i -lt 60;$i++){try{return Invoke-RestMethod $url -TimeoutSec 5 -ErrorAction Stop}catch{Start-Sleep 3}}
 throw "Timeout $url"
}
function Wait-Line($pattern) {
 for($i=0;$i -lt 45;$i++){
  $logs=docker compose @dc logs --since 3m flink-taskmanager
  $matching=@($logs | Select-String -SimpleMatch $pattern | Select-Object -Last 1)
  if($matching.Count){Log $matching[0].Line;return $true}
  Start-Sleep 2
 }
 Log "Timeout: $pattern";return $false
}
function Update-Rule($value) {
 docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c "UPDATE public.alert_rules SET threshold_mps = $value WHERE rule_id = 'high_speed';" | ForEach-Object {Log $_}
 if($LASTEXITCODE -ne 0){throw "UPDATE failed"}
}
function Send-Test {
 $test='{"state":["a0e001","TEST01","Morocco",null,null,null,null,null,false,230.0]}'
 $test | docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic opensky.states.alert-test
 if($LASTEXITCODE -ne 0){throw "Kafka send failed"}
}
$started=Get-Date
$result=[ordered]@{status="BLOCKED";test="synthetic 230 m/s on opensky.states.alert-test"}
try {
 docker compose @dc up -d postgres connect kafka 2>&1 | Out-File -Encoding UTF8 audit/evidence/R05_start.log
 if($LASTEXITCODE -ne 0){throw "compose CDC start failed"}
 $pgReady=$false
 for($i=0;$i -lt 40;$i++){docker compose @dc exec -T postgres pg_isready -U aerowatch -d aerowatch 2>$null | Out-Null;if($LASTEXITCODE -eq 0){$pgReady=$true;break};Start-Sleep 3}
 if(!$pgReady){throw "PostgreSQL not ready"}
 $ddl="CREATE TABLE IF NOT EXISTS public.alert_rules (rule_id TEXT PRIMARY KEY, threshold_mps NUMERIC(8,2) NOT NULL); INSERT INTO public.alert_rules VALUES ('high_speed',250) ON CONFLICT (rule_id) DO NOTHING; SELECT * FROM public.alert_rules; SHOW wal_level;"
 docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c $ddl | ForEach-Object {Log $_}
 if($LASTEXITCODE -ne 0){throw "DDL failed"}
 $null=Wait-Local 'http://127.0.0.1:8083/'
 $dbPassword=(docker compose @dc exec -T postgres printenv POSTGRES_PASSWORD | Out-String).Trim()
 if(!$dbPassword){throw "missing runtime secret"}
 $config=@{'connector.class'='io.debezium.connector.postgresql.PostgresConnector';'database.hostname'='postgres';'database.port'='5432';'database.user'='aerowatch';'database.password'=$dbPassword;'database.dbname'='aerowatch';'topic.prefix'='aerowatch';'table.include.list'='public.alert_rules';'plugin.name'='pgoutput';'slot.name'='aerowatch_alert_rules';'publication.name'='aerowatch_alert_rules';'publication.autocreate.mode'='filtered';'decimal.handling.mode'='double'} | ConvertTo-Json
 try{$null=Invoke-RestMethod -Method Put -Uri 'http://127.0.0.1:8083/connectors/alert-rules/config' -ContentType 'application/json' -Body $config -ErrorAction Stop}catch{throw "Connector registration failed (response omitted to protect local credentials)"}finally{Remove-Variable dbPassword,config -ErrorAction SilentlyContinue}
 $ready=$false
 for($i=0;$i -lt 40;$i++){
  $s=Invoke-RestMethod 'http://127.0.0.1:8083/connectors/alert-rules/status'
  if($s.connector.state -eq 'RUNNING' -and $s.tasks[0].state -eq 'RUNNING'){$ready=$true;break}
  Start-Sleep 4
 }
 $result.connector=$s.connector.state
 $result.task=$s.tasks[0].state
 if(!$ready){throw 'Connector/task not RUNNING'}
 docker compose @dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic opensky.states.alert-test --partitions 1 --replication-factor 1 | ForEach-Object {Log $_}
 docker compose @dc up -d flink-jobmanager flink-taskmanager 2>&1 | Out-File -Encoding UTF8 audit/evidence/R05_flink_start.log
 if($LASTEXITCODE -ne 0){throw "Flink start failed"}
 $overview=Wait-Local 'http://127.0.0.1:8081/overview'
 for($i=0;$i -lt 30 -and $overview.taskmanagers -lt 1;$i++){Start-Sleep 3;$overview=Wait-Local 'http://127.0.0.1:8081/overview'}
 $result.taskmanagers=$overview.taskmanagers
 $result.slots=$overview.'slots-total'
 if($overview.taskmanagers -lt 1){throw 'No TaskManager'}
 docker compose @dc cp ./flink/target/speed-alerts-1.0.jar flink-jobmanager:/tmp/speed-alerts.jar
 docker compose @dc exec -T flink-jobmanager flink run -d -m flink-jobmanager:8081 -c SpeedAlerts /tmp/speed-alerts.jar | ForEach-Object {Log $_}
 if($LASTEXITCODE -ne 0){throw 'Flink submit failed'}
 Start-Sleep 8
 $jobs=Invoke-RestMethod 'http://127.0.0.1:8081/jobs/overview'
 $result.job_id=($jobs.jobs | Where-Object state -eq 'RUNNING' | Select-Object -First 1).jid
 if(!$result.job_id){throw 'No RUNNING job'}
 Update-Rule 220
 if(!(Wait-Line 'REGLE ACTIVE : 220.0')){throw 'Flink did not adopt 220'}
 Start-Sleep 2
 Send-Test
 $result.alert_220=Wait-Line 'ALERTE | avion=a0e001 | vitesse=230.0 | seuil=220.0'
 Update-Rule 250
 if(!(Wait-Line 'REGLE ACTIVE : 250.0')){throw 'Flink did not adopt 250'}
 Send-Test
 $result.ok_250=Wait-Line 'OK | avion=a0e001 | vitesse=230.0 | seuil=250.0'
 $result.same_job=(Invoke-RestMethod 'http://127.0.0.1:8081/jobs/overview').jobs.jid -contains $result.job_id
 if($result.alert_220 -and $result.ok_250 -and $result.same_job){$result.status='PASS'}else{$result.status='FAIL'}
 # Observe deletion using a different threshold before deletion to distinguish stale state.
 Update-Rule 220
 Start-Sleep 4
 docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c "DELETE FROM public.alert_rules WHERE rule_id='high_speed';" | ForEach-Object {Log $_}
 Start-Sleep 6
 $deleteAt=[DateTime]::UtcNow.ToString('o')
 Send-Test
 Start-Sleep 8
 $after=docker compose @dc logs --since $deleteAt flink-taskmanager
 $result.stale_threshold_after_delete=($after | Select-String -SimpleMatch 'ALERTE | avion=a0e001 | vitesse=230.0 | seuil=220.0') -ne $null
 $after | Select-String 'ALERTE|OK|REGLE ACTIVE' | ForEach-Object {Log $_.Line}
 docker compose @dc exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c "INSERT INTO public.alert_rules VALUES ('high_speed',250) ON CONFLICT (rule_id) DO UPDATE SET threshold_mps=excluded.threshold_mps;" | ForEach-Object {Log $_}
 Start-Sleep 4
 # Cancel/re-submit only this isolated job, not a user's job.
 docker compose @dc exec -T flink-jobmanager flink cancel -m flink-jobmanager:8081 $result.job_id | ForEach-Object {Log $_}
 docker compose @dc exec -T flink-jobmanager flink run -d -m flink-jobmanager:8081 -c SpeedAlerts /tmp/speed-alerts.jar | ForEach-Object {Log $_}
 Start-Sleep 12
 $jobs=Invoke-RestMethod 'http://127.0.0.1:8081/jobs/overview'
 $result.restarted_job=($jobs.jobs | Where-Object state -eq 'RUNNING' | Select-Object -First 1).jid
 $restartAt=[DateTime]::UtcNow.ToString('o')
 Send-Test
 Start-Sleep 8
 $restartLogs=docker compose @dc logs --since $restartAt flink-taskmanager
 $result.restart_ok_250=($restartLogs | Select-String -SimpleMatch 'OK | avion=a0e001 | vitesse=230.0 | seuil=250.0') -ne $null
 $restartLogs | Select-String 'ALERTE|OK|REGLE ACTIVE' | ForEach-Object {Log $_.Line}
 # Read CDC envelopes with no credentials, only rule operation/threshold.
 $messages=docker compose @dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic aerowatch.public.alert_rules --from-beginning --max-messages 7 --timeout-ms 15000 2>$null
 $events=@(foreach($line in $messages){try{$p=($line | ConvertFrom-Json -ErrorAction Stop).payload;[pscustomobject]@{op=$p.op;threshold=$p.after.threshold_mps}}catch{}})
 $result.cdc_events=$events
}catch{
 $result.error=$_.Exception.Message
 Log $result.error
 if($result.job_id -and $result.status -eq 'BLOCKED'){$result.status='FAIL'}
}finally{
 $result.duration_seconds=((Get-Date)-$started).TotalSeconds
 $result | ConvertTo-Json -Depth 8 | Tee-Object audit/evidence/R05_result.json
 # Keep the test volumes; stop only CDC/Flink services of this project.
 docker compose @dc stop flink-taskmanager flink-jobmanager connect postgres
}
