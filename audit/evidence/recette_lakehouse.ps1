$sp=@('--master','local[2]','--conf','spark.jars.ivy=/app/data/raw/recette-ivy','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog','--conf','spark.sql.session.timeZone=UTC','--packages','io.delta:delta-spark_2.12:3.2.0')
$dc=@('-p','aerowatch-recette','-f','compose.yaml','-f','audit/evidence/recette.runtime.yaml')
function Job($name,$path,$extra=@()) {
 $t=Get-Date
 docker compose @dc run --rm --no-deps spark @sp $path @extra 2>&1 | Out-File -Encoding UTF8 "audit/evidence/$name.log"
 $rc=$LASTEXITCODE
 "$name code=$rc durée=$(((Get-Date)-$t).TotalSeconds)s" | Tee-Object -Append audit/evidence/R06_R07_R09_execution.txt
 return $rc
}
if(!(Test-Path data/delta/bronze/opensky_stream/_delta_log)){exit 2}
if(!(Test-Path data/delta/silver/opensky_history/_delta_log)){
 $r=Job 'R06_history_silver_retry' '/app/lakehouse/build_opensky_history_silver.py'
}
$r=Job 'R06_stream_silver' '/app/lakehouse/build_opensky_stream_silver.py'
$r=Job 'R06_quarantine' '/app/lakehouse/test_opensky_quarantine.py'
$r=Job 'R07_reconciliation_synthetic' '/app/lakehouse/build_opensky_silver.py' @('--test-reconciliation')
$r=Job 'R07_silver_common' '/app/lakehouse/build_opensky_silver.py'
if(!(Test-Path data/delta/silver/opensky_observations/_delta_log)){exit 3}
$r=Job 'R09_gold_hourly' '/app/lakehouse/build_opensky_gold.py'
$r=Job 'R09_gold_zones' '/app/lakehouse/build_opensky_gold_zones.py'
$r=Job 'R10_segments' '/app/lakehouse/build_opensky_trajectory_segments.py'
$r=Job 'R09_independent' '/app/audit/evidence/verifier_delta.py' @('lakehouse','/app/audit/evidence/R09_lakehouse.json','2026-12-17')
# Export snapshot of actual date even if ML or Airflow not yet available; script handles missing scores.
$r=Job 'R11_snapshot' '/app/lakehouse/export_dashboard.py' @('2026-12-17')
