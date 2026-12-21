"""Isolated negative native GX demonstration, no Delta writer."""
import pandas as pd
from uuid import uuid4
from gx_docs import ROOT, GX_ROOT, native_validate, record_validation, build_docs, atomic_json
from gx_rules import rules_for

if __name__=="__main__":
    root=GX_ROOT.with_name("gx_negative")
    rule=next(r for r in rules_for("opensky_observations") if getattr(r,"column",None)=="latitude" and type(r).__name__=="ExpectColumnValuesToBeBetween")
    result=native_validate(pd.DataFrame({"latitude":[95.0]}),"latitude_fixture","pandas",uuid4().hex,root=root,rules=[rule])
    result.update({"mode":"isolated_test_fixture","rows":1,"delta_version":None,
                   "publication_status":"ISOLATED_FIXTURE"})
    assert result["success"] is False and result["statistics"]["unsuccessful_expectations"]==1
    assert result["checks"][0]["metrics"]["unexpected_count"]==1
    record_validation(result,root)
    build_docs(root=root,quarantine=[])
    atomic_json(ROOT/"audit/sprint3_2a/evidence/negative_validation.json",result)
    print("GX negative PASS: latitude 95 rejected; no Delta writes.")
