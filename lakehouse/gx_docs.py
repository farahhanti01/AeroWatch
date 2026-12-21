"""Native GX 1.1 Data Docs persistence for AeroWatch.
The GX context, native results and publication metadata live under ignored exports.
"""
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

os.environ["GX_ANALYTICS_ENABLED"] = "false"
from gx_rules import rules_for

ROOT = Path(__file__).resolve().parents[1]
EXPORTS = ROOT / "data/delta/exports"
GX_ROOT = EXPORTS / "gx"
DATASETS = {
    "airports": "airports", "metar": "metar", "opensky_history": "opensky_history",
    "opensky_stream": "opensky_stream", "opensky_observations": "opensky_observations",
    "enriched": "flight_observations_enriched",
}
RESULT_FORMAT = {"result_format": "SUMMARY", "partial_unexpected_count": 0,
                 "include_unexpected_rows": False, "return_unexpected_index_query": False}


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid4().hex + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    temp.replace(path)


def context_at(root=GX_ROOT):
    import great_expectations as gx
    root.mkdir(parents=True, exist_ok=True)
    return gx.get_context(mode="file", project_root_dir=str(root))


def required_columns(rules):
    selected = set()
    for rule in rules:
        if getattr(rule, "column", None):
            selected.add(rule.column)
        selected.update(getattr(rule, "column_list", None) or [])
    return sorted(selected)


def category(kind):
    kind = kind.replace("_", "").lower()
    if "notbenull" in kind:
        return "Completeness"
    if "unique" in kind:
        return "Uniqueness"
    if "rowcount" in kind:
        return "Volume"
    if "matchregex" in kind or "between" in kind:
        return "Validity"
    return "Other"


def native_validate(frame, name, backend, attempt, root=GX_ROOT, rules=None):
    """Run the actual existing expectations via a persistent GX Checkpoint."""
    import great_expectations as gx
    from great_expectations.core.run_identifier import RunIdentifier
    context = context_at(root)
    rules = rules if rules is not None else rules_for(name)
    source_name = "aerowatch_" + backend
    try:
        source = context.data_sources.get(source_name)
    except (KeyError, LookupError):
        source = (context.data_sources.add_spark(name=source_name) if backend == "spark"
                  else context.data_sources.add_pandas(name=source_name))
    try:
        asset = source.get_asset(name)
    except (KeyError, LookupError, ValueError):
        asset = source.add_dataframe_asset(name=name)
    try:
        batch_definition = asset.get_batch_definition("candidate")
    except (KeyError, LookupError, ValueError):
        batch_definition = asset.add_batch_definition_whole_dataframe("candidate")

    # GX 1.1 factories expose get/add; retain the existing suite if its rule contract is unchanged.
    from great_expectations.exceptions import DataContextError
    contract = json.dumps([r.configuration.to_json_dict() for r in rules], sort_keys=True, default=str)
    revision = hashlib.sha256(contract.encode()).hexdigest()[:10]
    suite_name = "aerowatch_" + name + "_" + revision
    try:
        suite = context.suites.get(suite_name)
    except DataContextError:
        suite = context.suites.add(gx.ExpectationSuite(name=suite_name, expectations=rules))
    definition_name = backend + "_" + name + "_" + revision
    try:
        definition = context.validation_definitions.get(definition_name)
    except DataContextError:
        definition = context.validation_definitions.add(
            gx.ValidationDefinition(name=definition_name, data=batch_definition, suite=suite))
    try:
        checkpoint = context.checkpoints.get(definition_name)
    except DataContextError:
        checkpoint = context.checkpoints.add(gx.Checkpoint(
            name=definition_name, validation_definitions=[definition], actions=[],
            result_format=RESULT_FORMAT))
    selected = required_columns(rules)
    # Project only checked columns, keeping every row and the exact rule semantics.
    candidate = frame.select(*selected) if backend == "spark" else frame[selected]
    run_name = f"{name}__{attempt}"
    result = checkpoint.run(batch_parameters={"dataframe": candidate},
                            run_id=RunIdentifier(run_name=run_name, run_time=datetime.now(timezone.utc)))
    if len(result.run_results) != 1:
        raise RuntimeError("Expected a single GX validation result")
    identifier, validation = next(iter(result.run_results.items()))
    document = validation.to_json_dict()
    checks = []
    rule_names = {type(rule).__name__.lower(): type(rule).__name__ for rule in rules}
    for item in document["results"]:
        config = item["expectation_config"]
        kind = config.get("type") or config.get("expectation_type")
        kwargs = config.get("kwargs", {})
        values = item.get("result") or {}
        checks.append({"expectation": rule_names.get(kind.replace("_", "").lower(), kind), "column": kwargs.get("column"),
                       "columns": kwargs.get("column_list"), "category": category(kind),
                       "success": bool(item["success"]),
                       "parameters": {key: kwargs[key] for key in ("min_value", "max_value", "regex", "mostly") if key in kwargs},
                       "metrics": {key: values[key] for key in ("observed_value", "element_count", "unexpected_count", "unexpected_percent", "missing_count", "missing_percent") if key in values}})
    return {"dataset": name, "attempt": attempt, "utc": datetime.now(timezone.utc).isoformat(),
            "backend": backend, "gx_version": gx.__version__, "run_name": run_name,
            "identifier": list(identifier.to_tuple()), "success": bool(validation.success),
            "statistics": document["statistics"], "checks": checks}


def record_validation(record, root=GX_ROOT):
    atomic_json(root / "records" / (record["attempt"] + ".json"), record)


def build_docs(root=GX_ROOT, quarantine=None):
    """Generate only GX's native site and publish a small safe frontend manifest."""
    from great_expectations.data_context.types.resource_identifiers import ValidationResultIdentifier
    context = context_at(root)
    context.build_data_docs()
    site = Path(context.root_directory) / "uncommitted/data_docs/local_site"
    index = site / "index.html"
    if not index.is_file():
        raise RuntimeError(f"Native Data Docs index missing: {index}")
    runs = []
    for file in sorted((root / "records").glob("*.json")):
        record = json.loads(file.read_text(encoding="utf-8"))
        # GX 1.1's Windows file URI can contain backslashes. Resolve the native
        # site path from its validation-result identifier rather than guessing a URL.
        identifier = ValidationResultIdentifier.from_tuple(tuple(record["identifier"]))
        native_path = site / "validations" / Path(*identifier.to_tuple())
        native_path = native_path.with_name(native_path.name + ".html")
        if native_path.is_file():
            record["url"] = "/gx/" + native_path.relative_to(site).as_posix()
        runs.append(record)
    legacy = []
    for file in sorted((EXPORTS / "quality").glob("*.json")):
        report = json.loads(file.read_text(encoding="utf-8"))
        if report.get("dataset") in DATASETS:
            legacy.append({k:report.get(k) for k in ("dataset","attempt","utc","status","rows","checks","delta_version")})
    manifest={"index":"/gx/index.html","generated_at":datetime.now(timezone.utc).isoformat(),
              "native":sorted(runs,key=lambda r:r["utc"],reverse=True),
              "legacy":sorted(legacy,key=lambda r:r["utc"],reverse=True)}
    previous = root / "manifest.json"
    if quarantine is None and previous.is_file():
        quarantine = json.loads(previous.read_text(encoding="utf-8")).get("quarantine")
    manifest["quarantine"] = quarantine or []
    atomic_json(previous,manifest)
    return manifest
