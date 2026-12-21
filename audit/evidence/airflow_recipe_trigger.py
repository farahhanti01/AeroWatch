"""Trigger a manual recipe DAG without PowerShell native JSON quoting."""
import json
import subprocess
import sys
run_id, day = sys.argv[1:]
subprocess.run(["airflow", "dags", "trigger", "--run-id", run_id, "--conf", json.dumps({"jour_export": day}), "aerowatch_lakehouse"], check=True)
