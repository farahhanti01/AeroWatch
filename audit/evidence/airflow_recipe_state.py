"""Read-only Airflow recipe evidence, no credentials or raw observations."""
import sys
import sqlite3
import json
import re
from pathlib import Path
mode, run_id = sys.argv[1:]
if mode == "state":
    with sqlite3.connect("file:/opt/airflow/airflow.db?mode=ro", uri=True) as db:
        db.row_factory = sqlite3.Row
        run = db.execute("select run_id,state,start_date,end_date from dag_run where dag_id=? and run_id=?", ("aerowatch_lakehouse",run_id)).fetchone()
        tasks = db.execute("select task_id,state,try_number,start_date,end_date,duration from task_instance where dag_id=? and run_id=? order by task_id",("aerowatch_lakehouse",run_id)).fetchall()
        print(json.dumps({"run":dict(run) if run else None,"tasks":[dict(task) for task in tasks]}))
elif mode == "logs":
    root = Path("/opt/airflow/logs") / "dag_id=aerowatch_lakehouse" / f"run_id={run_id}"
    pattern = re.compile(r"Observations historiques|Observations valides|Observations rejet|Total Silver|Nombre de cl|Lignes retir|Test r.ussi|: OK|: .CHEC|Segments cr|Segments complets|Segments d.entra|Segments d..valuation|silhouette|k retenu|Essai MLflow|Segments not|Export :|Traceback|Error:|ERROR -|exit code", re.I)
    for log in sorted(root.rglob("*.log")):
        for line in log.read_text(errors="replace").splitlines():
            if pattern.search(line):
                print(log.parent.name, line.strip())
else:
    raise ValueError(mode)
