import json
from pathlib import Path
from collections import Counter
from deltalake import DeltaTable
import great_expectations as gx
from gx_docs import DATASETS, GX_ROOT, context_at

ROOT=Path(__file__).resolve().parents[1]
manifest=json.loads((GX_ROOT/"manifest.json").read_text(encoding="utf-8"))
assert len(manifest["native"])==6 and len(manifest["legacy"])==12
latest={}
for r in manifest["legacy"]:latest.setdefault(r["dataset"],r)
results=[]
for r in manifest["native"]:
    location=GX_ROOT/"gx/uncommitted/validations"/Path(*r["identifier"])
    stored=location.with_name(location.name+".json")
    native=json.loads(stored.read_text(encoding="utf-8"))
    html=GX_ROOT/"gx/uncommitted/data_docs/local_site"/r["url"].removeprefix("/gx/")
    assert html.is_file() and "Evaluated Expectations" in html.read_text(encoding="utf-8")
    assert native["statistics"]==r["statistics"] and native["success"]==r["success"]
    assert r["delta_version"]==DeltaTable(str(ROOT/"data/delta/silver"/DATASETS[r["dataset"]])).version()
    assert r["rows"]==latest[r["dataset"]]["rows"]
    assert Counter((v["expectation"],v["column"],v["success"]) for v in r["checks"])==Counter((v["expectation"],v["column"],v["success"]) for v in latest[r["dataset"]]["checks"])
    # No unexpected raw values are persisted; the result format retains aggregate metrics.
    for check in native["results"]:
        detail=check.get("result",{})
        for key in ("unexpected_list","unexpected_index_list","partial_unexpected_list","partial_unexpected_counts","unexpected_rows"):
            assert not detail.get(key), (r["dataset"],key)
    results.append({"dataset":r["dataset"],"version":r["delta_version"],"rows":r["rows"],"success":r["statistics"]["successful_expectations"],"url":r["url"]})
assert sum(r["success"] for r in results)==36
assert sum(r["rows"] for r in manifest["quarantine"])==19
assert manifest["quarantine"][1]["reasons"][0]["count"]==19
context=context_at()
result={"gx_version":gx.__version__,"suites":len(list(context.suites.all())),"checkpoints":len(list(context.checkpoints.all())),
        "validation_definitions":len(list(context.validation_definitions.all())),"validations":results,"legacy":len(manifest["legacy"]),
        "quarantine":manifest["quarantine"],"native_negative_isolated":True}
print(json.dumps(result,ensure_ascii=False,indent=2))
