"""Create/verify a restricted AeroWatch snapshot bundle; never include credentials."""
import argparse
import os
import hashlib
import json
import re
import zipfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
RUNS=(("sprint2","213202884033903391","8e15b36b4733487e94785606b7aa7d69"),
      ("sprint25","597878063464127573","25c948cd18ab421f919ceb2719a7e8e8"))
MANIFEST="SNAPSHOT_MANIFEST.json"
def digest(data):return hashlib.sha256(data).hexdigest()
def candidates():
    roots=["data/delta/exports/bi","data/delta/exports/operations","data/delta/exports/quality","data/delta/exports/gx",
           "data/delta/gold/historical_motion_scores","data/delta/gold/opensky_trajectory_scores"]
    files={ROOT/"data/delta/exports/dashboard.json"}
    for folder,exp,run in RUNS:
        roots.extend([f"data/raw/{folder}/models/{run}",f"data/mlflow/{exp}/{run}"])
        files.add(ROOT/f"data/mlflow/{exp}/meta.yaml")
    for folder in roots:
        directory=ROOT/folder
        if not directory.is_dir():raise RuntimeError(f"Missing required directory: {folder}")
        files.update(p for p in directory.rglob("*") if p.is_file())
    # Only report captures and scenario proofs intended for the authorized team.
    for p in (ROOT/"audit").rglob("*"):
        if not p.is_file() or "evidence" not in p.parts:continue
        if p.suffix.lower() in {".png",".jpg",".jpeg",".geojson",".csv"} or p.name in {"browser_ml.json","ml_independent.json","browser_geo.json","geo_independent.json","browser_analytics.json","independent_analytics.json","context_tests.json","browser_gx.json","gx_validation_proof.json","negative_validation.json","refresh_dry_run.json","dashboard_links.json","independent_validation.json"}:
            if "failure" not in p.name.lower():files.add(p)
    return sorted(files)
def secrets():
    values=[]
    env=ROOT/".env"
    if env.is_file():
        for line in env.read_text(encoding="utf-8-sig").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key,value=line.split("=",1);value=value.strip().strip("'").strip('"')
                if len(value)>=8:values.append((key,value.encode("utf8")))
    return values
def allowed(name):
    p=Path(name)
    if p.is_absolute() or ".." in p.parts or chr(92) in name or ":" in name:return False
    prefixes=("data/delta/exports/","data/delta/gold/historical_motion_scores/","data/delta/gold/opensky_trajectory_scores/","data/raw/sprint2/models/","data/raw/sprint25/models/","data/mlflow/","audit/")
    return any(name.startswith(x) for x in prefixes) and not any(part in {".env",".env.local","node_modules",".next"} for part in p.parts)
def create(destination):
    destination.parent.mkdir(parents=True,exist_ok=True)
    if destination.exists():raise RuntimeError("Archive already exists; choose a different name.")
    files=candidates();values=secrets();entries=[]
    with zipfile.ZipFile(destination,"x",compression=zipfile.ZIP_DEFLATED,compresslevel=6) as archive:
        for path in files:
            name=path.relative_to(ROOT).as_posix()
            if not allowed(name):raise RuntimeError("Unexpected path: "+name)
            data=path.read_bytes()
            matched=[key for key,value in values if value in data]
            if matched:raise RuntimeError("Local secret match in "+name+" ("+", ".join(matched)+")")
            if re.search(rb"(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----)",data):
                raise RuntimeError("Credential pattern in "+name)
            archive.writestr(name,data)
            entries.append({"path":name,"size":len(data),"sha256":digest(data)})
        archive.writestr(MANIFEST,json.dumps({"format":1,"classification":"restricted-team","sprint":"3.6","files":entries},indent=2))
    print(f"{len(entries)} files; {destination.stat().st_size} bytes; SHA-256 {digest(destination.read_bytes())}")
def long_path(path):
    if os.name == "nt":
        prefix = chr(92)*2 + "?" + chr(92)
        return Path(prefix + str(path))
    return path

def restore(source,root,verify_only=False):
    with zipfile.ZipFile(source) as archive:
        manifest=json.loads(archive.read(MANIFEST))
        if manifest.get("format")!=1 or manifest.get("classification")!="restricted-team":raise RuntimeError("Invalid manifest")
        entries=manifest["files"]
        names=[e["path"] for e in entries]
        if len(set(names))!=len(names) or set(archive.namelist())!=set(names)|{MANIFEST}:raise RuntimeError("Archive entries do not match manifest")
        for e in entries:
            name=e["path"]
            if not allowed(name):raise RuntimeError("Disallowed path "+name)
            data=archive.read(name)
            if len(data)!=e["size"] or digest(data)!=e["sha256"]:raise RuntimeError("Hash mismatch: "+name)
            target=(root/name).resolve()
            if not target.is_relative_to(root):raise RuntimeError("Unsafe target: "+name)
            target=long_path(target)
            if not verify_only and target.exists():
                existing=target.read_bytes()
                if digest(existing)!=e["sha256"]:
                    # Git can normalize line endings in shared text evidence.
                    same_text=target.suffix.lower() in {".json",".csv",".geojson"} and existing.replace(b"\r\n",b"\n")==data.replace(b"\r\n",b"\n")
                    if not same_text:raise RuntimeError("Existing file differs: "+name)
        if not verify_only:
            for e in entries:
                target=long_path((root/e["path"]).resolve())
                if not target.exists():
                    target.parent.mkdir(parents=True,exist_ok=True)
                    target.write_bytes(archive.read(e["path"]))
        print(f"{len(entries)} entries verified"+(" (no extraction)" if verify_only else " and restored"))
if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("action",choices=["create","restore","verify"])
    parser.add_argument("archive",type=Path)
    args=parser.parse_args()
    if args.action=="create":create(args.archive.resolve())
    else:restore(args.archive.resolve(),ROOT,args.action=="verify")
