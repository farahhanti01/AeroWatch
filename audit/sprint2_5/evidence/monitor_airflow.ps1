$ErrorActionPreference='Continue'
$dc=@('-p','aerowatch-recette')
$ev='audit/sprint2_5/evidence'
for($n=1;$n -le 2;$n++){
 $id="sprint25-20261218-0$n"
 $raw=docker compose @dc exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state $id
 $observed=$raw|ConvertFrom-Json
 if(!$observed.run){docker compose @dc exec -T airflow python /app/audit/evidence/airflow_recipe_trigger.py $id 2026-12-17;if($LASTEXITCODE -ne 0){throw "Trigger $id failed"}}
 $last=''
 while($true){
  $raw=docker compose @dc exec -T airflow python /app/audit/evidence/airflow_recipe_state.py state $id
  $raw|Set-Content -Encoding UTF8 "$ev/airflow_implementation_run${n}_state.json"
  $state=$raw|ConvertFrom-Json
  $summary=($state.tasks|Where-Object state|ForEach-Object {"$($_.task_id)=$($_.state)"}) -join ', '
  if($summary -ne $last){Add-Content -Encoding UTF8 "$ev/airflow_implementation_progress.log" "$(Get-Date -Format o) $id $summary";$last=$summary;Write-Output "$id $summary"}
  if($state.run.state -eq 'success'){break}
  if($state.run.state -eq 'failed'){throw "DAG $id failed"}
  Start-Sleep 15
 }
 if(!(Test-Path "$ev/verification_run${n}.json")){
  docker compose @dc exec -T airflow python /app/audit/evidence/airflow_recipe_state.py logs $id|Set-Content -Encoding UTF8 "$ev/airflow_implementation_run${n}_logs.txt"
  python audit/sprint2/evidence/verify_bi.py "$ev/bi_implementation_run${n}.json"
  if($LASTEXITCODE -ne 0){throw "BI verification failed $n"}
  python "$ev/verify_sprint25.py" "$ev/verification_run${n}.json"
  if($LASTEXITCODE -ne 0){throw "Sprint 25 verification failed $n"}
 }
}
$a=Get-Content "$ev/verification_run1.json" -Raw|ConvertFrom-Json
$b=Get-Content "$ev/verification_run2.json" -Raw|ConvertFrom-Json
$comparison=@(foreach($item in $a.olap.PSObject.Properties){$name=$item.Name;[pscustomobject]@{table=$name;equal=($item.Value.fingerprint -eq $b.olap.$name.fingerprint);rows=$b.olap.$name.rows}})
$orig=Get-Content audit/sprint2/evidence/bi_run3.json -Raw|ConvertFrom-Json
$c=Get-Content "$ev/bi_implementation_run1.json" -Raw|ConvertFrom-Json
$d=Get-Content "$ev/bi_implementation_run2.json" -Raw|ConvertFrom-Json
$old=@(foreach($item in $orig.tables.PSObject.Properties){$name=$item.Name;[pscustomobject]@{table=$name;baseline_equal=($item.Value.sha256 -eq $c.tables.$name.sha256);repeat_equal=($c.tables.$name.sha256 -eq $d.tables.$name.sha256);rows=$d.tables.$name.rows}})
[ordered]@{olap=$comparison;prior_gold=$old;ml_score_fingerprint_equal=($a.historical_ml.scores_fingerprint -eq $b.historical_ml.scores_fingerprint);ml_k_equal=($a.historical_ml.k -eq $b.historical_ml.k);catalog_counts_equal=(($a.catalog_rows|ConvertTo-Json -Compress) -eq ($b.catalog_rows|ConvertTo-Json -Compress))}|ConvertTo-Json -Depth 8|Set-Content -Encoding UTF8 "$ev/idempotence_implementation.json"
