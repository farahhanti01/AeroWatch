# Credential rotation: backup, dedicated role, existing connector/slot/publication, verified logins.
$ErrorActionPreference='Stop'
$ev='audit/sprint2_5/evidence'
$envFile=Join-Path (Get-Location) '.env'
function NewSecret {
 $bytes=New-Object byte[] 24
 $rng=[Security.Cryptography.RandomNumberGenerator]::Create()
 try{$rng.GetBytes($bytes)}finally{$rng.Dispose()}
 ([BitConverter]::ToString($bytes)).Replace('-','').ToLowerInvariant()
}
function ReadSecret($name) {
 $line=Get-Content -LiteralPath $envFile|Where-Object {$_ -like "$name=*"}|Select-Object -Last 1
 if(!$line){throw "Missing local variable $name"}
 $line.Substring($name.Length+1)
}
$priorAdmin=ReadSecret 'AEROWATCH_POSTGRES_PASSWORD'
$old=Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/config
$priorCDC=$old.'database.password'
if($old.'database.user' -ne 'aerowatch' -or !$priorCDC){throw 'Unexpected original connector account'}
$backup=$old|ConvertTo-Json -Depth 10|ConvertFrom-Json
$backup.'database.password'=''
$backup|ConvertTo-Json -Depth 10|Set-Content -Encoding UTF8 data/raw/sprint25/security_connector_before.json
$beforeOffsets=Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/offsets
$beforeOffsets|ConvertTo-Json -Depth 15|Set-Content -Encoding UTF8 "$ev/connect_offsets_security_before.json"
docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT pubname,puballtables FROM pg_publication; SELECT slot_name,active,restart_lsn,confirmed_flush_lsn FROM pg_replication_slots;"|Set-Content -Encoding UTF8 "$ev/pg_security_before.txt"
$cdc=NewSecret
$admin=NewSecret
$lines=@(Get-Content -LiteralPath $envFile|Where-Object {$_ -notmatch '^AEROWATCH_PREVIOUS_(POSTGRES|CDC)_PASSWORD='})
$lines+=@("AEROWATCH_PREVIOUS_POSTGRES_PASSWORD=$priorAdmin","AEROWATCH_PREVIOUS_CDC_PASSWORD=$priorCDC")
[IO.File]::WriteAllLines($envFile,[string[]]$lines,(New-Object Text.UTF8Encoding($false)))
try {
 $sql="CREATE ROLE aerowatch_cdc LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '$cdc'; GRANT CONNECT ON DATABASE aerowatch TO aerowatch_cdc; GRANT USAGE ON SCHEMA public TO aerowatch_cdc; GRANT SELECT ON TABLE public.alert_rules TO aerowatch_cdc;"
 $null=$sql|docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -q 2>&1
 if($LASTEXITCODE -ne 0){throw 'Role creation failed'}
 $cfg=$old|ConvertTo-Json -Depth 10|ConvertFrom-Json
 $cfg.'database.user'='aerowatch_cdc'
 $cfg.'database.password'=$cdc
 $cfg.'publication.autocreate.mode'='disabled'
 $null=Invoke-RestMethod -Method Put -Uri http://127.0.0.1:8083/connectors/alert-rules/config -ContentType 'application/json' -Body ($cfg|ConvertTo-Json -Depth 10 -Compress)
 $ready=$false
 for($i=0;$i -lt 30;$i++){
  $status=Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/status
  if($status.connector.state -eq 'RUNNING' -and $status.tasks.Count -gt 0 -and $status.tasks[0].state -eq 'RUNNING'){$ready=$true;break}
  Start-Sleep 2
 }
 if(!$ready){throw 'Connector readiness failed'}
 $status|ConvertTo-Json -Depth 8|Set-Content -Encoding UTF8 "$ev/connect_role_status.json"
 $null=$cdc|docker compose -p aerowatch-recette exec -T postgres sh -c 'read -r PGPASSWORD; export PGPASSWORD; psql -h 127.0.0.1 -U aerowatch_cdc -d aerowatch -v ON_ERROR_STOP=1 -c "SELECT current_user, count(*) FROM public.alert_rules GROUP BY current_user"' 2>&1
 if($LASTEXITCODE -ne 0){throw 'CDC login test failed'}
 $null=("ALTER ROLE aerowatch PASSWORD '$admin';")|docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -q 2>&1
 if($LASTEXITCODE -ne 0){throw 'Admin rotation failed'}
 $null=$admin|docker compose -p aerowatch-recette exec -T postgres sh -c 'read -r PGPASSWORD; export PGPASSWORD; psql -h 127.0.0.1 -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -c "SELECT current_user"' 2>&1
 if($LASTEXITCODE -ne 0){throw 'Admin login test failed'}
 $lines=@(Get-Content -LiteralPath $envFile|Where-Object {$_ -notmatch '^AEROWATCH_(POSTGRES|CDC)_PASSWORD='})
 $lines+=@("AEROWATCH_POSTGRES_PASSWORD=$admin","AEROWATCH_CDC_PASSWORD=$cdc")
 [IO.File]::WriteAllLines($envFile,[string[]]$lines,(New-Object Text.UTF8Encoding($false)))
 docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -c "SELECT rolname,rolsuper,rolreplication,rolcreaterole,rolcreatedb FROM pg_roles WHERE rolname IN ('aerowatch','aerowatch_cdc'); SELECT has_table_privilege('aerowatch_cdc','public.alert_rules','SELECT') AS can_read,has_table_privilege('aerowatch_cdc','public.alert_rules','UPDATE') AS can_update; SELECT pubname,puballtables FROM pg_publication; SELECT slot_name,active,restart_lsn,confirmed_flush_lsn FROM pg_replication_slots;" | Set-Content -Encoding UTF8 "$ev/pg_roles_after.txt"
 Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/offsets|ConvertTo-Json -Depth 15|Set-Content -Encoding UTF8 "$ev/connect_offsets_security_after.json"
 [ordered]@{status='PASS';admin_rotated=$true;cdc_dedicated_role=$true;local_env_only=$true;cdc_login_verified=$true;admin_login_verified=$true;connector_running=$true;publication='aerowatch_alert_rules';slot='aerowatch_alert_rules';end_to_end_pending=$true}|ConvertTo-Json|Set-Content -Encoding UTF8 "$ev/security_rotation.json"
}catch{
 $reason='Security migration failed; automatic rollback attempted'
 try{& ([scriptblock]::Create((Get-Content "$ev/security_rollback.ps1" -Raw -Encoding UTF8)));$reason='Security migration failed; previous credentials and connector restored'}catch{$reason='Security migration failed; rollback requires inspection'}
 $reason|Set-Content -Encoding UTF8 "$ev/security_rollback_result.txt"
 throw $reason
}
