"""Shared GE checks at the Silver publication boundary, with auditable outcomes."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

os.environ["GX_ANALYTICS_ENABLED"] = "false"

from pyspark import StorageLevel
from pyspark.sql import functions as F


class QualityGateError(ValueError):
    pass


from gx_rules import coordinate_rules, rules_for
from gx_docs import DATASETS, native_validate, record_validation


def validate(frame, name, rules=None):
    import great_expectations as gx
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="spark")
    batch = source.add_dataframe_asset(name=name).add_batch_definition_whole_dataframe("candidate").get_batch(
        batch_parameters={"dataframe": frame})
    results = []
    for rule in rules if rules is not None else rules_for(name):
        success = bool(batch.validate(rule).success)
        result = {"expectation": type(rule).__name__, "column": getattr(rule, "column", None),
                  "success": success}
        results.append(result)
        print("QUALITY", name, result["expectation"], result["column"], success)
    return results


def assert_quality(frame, name):
    results = validate(frame, name)
    if not all(r["success"] for r in results):
        raise QualityGateError(f"Quality failed: {name}")
    return results


def check_enriched(frame, original):
    if frame.count() != original.count() or frame.where("source='historique' AND station_id IS NOT NULL").count():
        raise QualityGateError("Cardinality or historical weather mismatch")
    if frame.where("station_id IS NOT NULL AND (observed_at > position_at OR weather_age_s IS NULL OR weather_distance_km IS NULL)").count():
        raise QualityGateError("Invalid weather join")
    if frame.where("airport_id IS NOT NULL AND airport_distance_km IS NULL").count():
        raise QualityGateError("Invalid airport join")


def publish_validated(frame, name, path, invariant=None):
    """Validate exactly the materialized candidate before atomically publishing Delta."""
    attempt = uuid4().hex
    directory = Path(os.getenv("AEROWATCH_QUALITY_LOG", "/app/data/delta/exports/quality"))
    directory.mkdir(parents=True, exist_ok=True)
    log = {"dataset": name, "attempt": attempt, "utc": datetime.now(timezone.utc).isoformat(),
           "destination": path, "status": "FAILED"}
    candidate = frame.persist(StorageLevel.DISK_ONLY)
    native = None
    try:
        log["rows"] = candidate.count()
        try:
            native = native_validate(candidate, name, "spark", attempt)
            log["checks"] = [{"expectation": r["expectation"], "column": r["column"],
                              "success": r["success"]} for r in native["checks"]]
            log["gx_status"] = "RECORDED"
        except Exception as exc:
            # Maintain the established publication gate if the documentation store is unavailable.
            # The separate Data Docs DAG task reports this missing native validation.
            log["gx_status"] = "UNAVAILABLE"
            log["gx_error_type"] = type(exc).__name__
            print("GX native persistence unavailable:", type(exc).__name__)
            log["checks"] = validate(candidate, name)
        if not all(r["success"] for r in log["checks"]):
            raise QualityGateError(f"Quality failed: {name}")
        if invariant:
            invariant(candidate)
        candidate.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
        log["status"] = "PUBLISHED"
        try:
            log["delta_version"] = candidate.sparkSession.sql(
                f"DESCRIBE HISTORY delta.`{path}`").select("version").first()[0]
        except Exception as exc:
            log["delta_version"] = None
            print("QUALITY Delta version unavailable:", type(exc).__name__)
    except QualityGateError as exc:
        quarantine = os.getenv("AEROWATCH_QUALITY_QUARANTINE", "/app/data/delta/quarantine/quality_gate")
        rejected_path = f"{quarantine}/{name}"
        candidate.withColumn("quality_attempt", F.lit(attempt)).withColumn(
            "quality_reason", F.lit(str(exc))).write.format("delta").mode("append").option(
            "mergeSchema", "true").save(rejected_path)
        log["quarantine"] = rejected_path
        log["reason"] = str(exc)
        raise
    finally:
        if native is not None:
            native.update({"mode": "pre_publication_candidate", "table": "silver/" + DATASETS[name],
                           "rows": log.get("rows"), "publication_status": log["status"],
                           "delta_version": log.get("delta_version")})
            try:
                record_validation(native)
            except Exception as exc:
                log["gx_status"] = "UNAVAILABLE"
                log["gx_error_type"] = type(exc).__name__
                print("GX native record unavailable:", type(exc).__name__)
        destination = directory / f"{name}_{attempt}.json"
        destination.write_text(json.dumps(log, indent=2), encoding="utf-8")
        candidate.unpersist()
