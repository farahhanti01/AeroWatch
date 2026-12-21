"""Check actual network authentication without printing or passing a password in argv."""
import json
import subprocess
from pathlib import Path

env={}
for line in Path(".env").read_text(encoding="utf-8-sig").splitlines():
    if "=" in line and not line.startswith("#"):
        key,value=line.split("=",1)
        env[key]=value
tests=[]
for account,var,expected in [
    ("aerowatch","AEROWATCH_POSTGRES_PASSWORD",True),
    ("aerowatch_cdc","AEROWATCH_CDC_PASSWORD",True),
    ("aerowatch","AEROWATCH_PREVIOUS_POSTGRES_PASSWORD",False),
]:
    command=["docker","compose","-p","aerowatch-recette","exec","-T","postgres","sh","-c",
             'IFS= read -r PGPASSWORD; export PGPASSWORD; exec psql -h postgres -U "$1" -d aerowatch -v ON_ERROR_STOP=1 -qAt -c "SELECT current_user"',
             "_",account]
    proc=subprocess.run(command,input=(env[var]+"\n").encode(),capture_output=True)
    success=proc.returncode==0 and proc.stdout.decode(errors="replace").strip()==account
    category="accepted" if success else "authentication rejected" if b"password authentication failed" in proc.stderr else "other failure"
    tests.append({"account":account,"credential_variable":var,"login_success":success,"expected":expected,"pass":success==expected,
                  "category":category})
Path("audit/sprint2_5/evidence/security_network_auth_final.json").write_text(json.dumps(tests,indent=2),encoding="utf-8")
print(json.dumps(tests,indent=2))
if not all(t["pass"] for t in tests):
    raise SystemExit(1)
