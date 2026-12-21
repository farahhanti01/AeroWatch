"""Verify active local credentials do not appear in source or Sprint 2.5 evidence."""
import json
from pathlib import Path
root=Path(".")
secret={}
for line in (root/".env").read_text(encoding="utf-8-sig").splitlines():
    if "=" in line:
        k,v=line.split("=",1)
        if k in ("AEROWATCH_POSTGRES_PASSWORD","AEROWATCH_CDC_PASSWORD") and v:
            secret[k]=v.encode()
assert len(secret)==2
files=[root/"compose.yaml",root/".env.example",root/"Guide_reprise_AeroWatch.md"]
for directory in ("airflow","ingestion","lakehouse","docs","audit/sprint2_5"):
    files += [p for p in Path(directory).rglob("*") if p.is_file() and "__pycache__" not in p.parts]
leaks=[]
for file in files:
    content=file.read_bytes()
    for key,value in secret.items():
        if value in content or value.decode().encode("utf-16-le") in content:
            leaks.append({"file":str(file),"variable":key})
result={"status":"PASS" if not leaks else "FAIL","files_scanned":len(files),"active_secrets_scanned":len(secret),"matches":leaks}
Path("audit/sprint2_5/evidence/secret_scan_final.json").write_text(json.dumps(result,indent=2))
print(json.dumps(result))
assert not leaks
