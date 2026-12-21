# Local rollback of the authorized Sprint 2.5 credential migration.
# Run only after a failed security test, preserving connector name, publication and slot.
$ErrorActionPreference='Stop'
$envFile=Join-Path (Get-Location) '.env'
function ReadSecret($name) {
 $line=Get-Content -LiteralPath $envFile|Where-Object {$_ -like "$name=*"}|Select-Object -Last 1
 if(!$line){throw "Missing rollback variable $name"}
 $line.Substring($name.Length+1)
}
$admin=ReadSecret 'AEROWATCH_PREVIOUS_POSTGRES_PASSWORD'
$old=Get-Content data/raw/sprint25/security_connector_before.json -Raw|ConvertFrom-Json
$old.'database.password'=ReadSecret 'AEROWATCH_PREVIOUS_CDC_PASSWORD'
$null=("ALTER ROLE aerowatch PASSWORD '$admin';")|docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -q 2>&1
if($LASTEXITCODE -ne 0){throw 'Rollback admin rotation failed'}
$null=Invoke-RestMethod -Method Put -Uri http://127.0.0.1:8083/connectors/alert-rules/config -ContentType 'application/json' -Body ($old|ConvertTo-Json -Depth 10 -Compress)
$ready=$false
for($i=0;$i -lt 30;$i++){
 $s=Invoke-RestMethod http://127.0.0.1:8083/connectors/alert-rules/status
 if($s.connector.state -eq 'RUNNING' -and $s.tasks.Count -gt 0 -and $s.tasks[0].state -eq 'RUNNING'){$ready=$true;break}
 Start-Sleep 2
}
if(!$ready){throw 'Rollback connector not ready'}
$null=docker compose -p aerowatch-recette exec -T postgres psql -U aerowatch -d aerowatch -v ON_ERROR_STOP=1 -q -c 'ALTER ROLE aerowatch_cdc NOLOGIN;' 2>&1
$lines=@(Get-Content -LiteralPath $envFile|Where-Object {$_ -notmatch '^AEROWATCH_(POSTGRES|CDC)_PASSWORD='})
$lines+=@("AEROWATCH_POSTGRES_PASSWORD=$admin")
[IO.File]::WriteAllLines($envFile,[string[]]$lines,(New-Object Text.UTF8Encoding($false)))
