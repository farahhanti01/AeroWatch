"""Native GX validation on the current published Delta versions, without writes to Delta."""
import argparse
from uuid import uuid4
from deltalake import DeltaTable
from gx_docs import DATASETS, GX_ROOT, ROOT, native_validate, record_validation, build_docs, required_columns
from gx_rules import rules_for
from gx_quarantine import columns_for, summary, table_names


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--dataset",choices=list(DATASETS))
    parser.add_argument("--remaining",action="store_true",help="Skip snapshots of the same published Delta version already validated")
    args=parser.parse_args()
    delta=ROOT/"data/delta"
    for name,table in DATASETS.items():
        if args.dataset and name!=args.dataset:
            continue
        source=DeltaTable(str(delta/"silver"/table))
        if args.remaining:
            import json
            if any(r.get("dataset")==name and r.get("delta_version")==source.version() and r.get("mode")=="published_snapshot_revalidation" and r.get("success") for r in (json.loads(f.read_text(encoding="utf-8")) for f in (GX_ROOT/"records").glob("*.json"))):
                print("GX retained",name,source.version(),flush=True);continue
        rules=rules_for(name)
        frame=source.to_pyarrow_table(columns=required_columns(rules)).to_pandas()
        attempt=uuid4().hex
        entry=native_validate(frame,name,"pandas",attempt,rules=rules)
        entry.update({"mode":"published_snapshot_revalidation","delta_version":source.version(),
                      "table":"silver/"+table,"rows":len(frame),"publication_status":"ALREADY_PUBLISHED"})
        record_validation(entry)
        print("GX",name,source.version(),len(frame),entry["statistics"],flush=True)
    quarantine=[]
    for name in table_names(delta/"quarantine"):
        table=DeltaTable(str(delta/"quarantine"/name))
        rows=table.to_pyarrow_table(columns=columns_for(name,[field.name for field in table.schema().fields])).to_pylist()
        quarantine.append(summary(name,rows,table.version()))
    manifest=build_docs(quarantine=quarantine)
    print("GX native results",len(manifest["native"]),"legacy",len(manifest["legacy"]),flush=True)


if __name__=="__main__":
    main()

