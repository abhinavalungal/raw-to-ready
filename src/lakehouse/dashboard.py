"""One-page dashboard: reads the finished tables and writes an HTML page that opens in any browser.

The page knows the three Silver tables (voyages, verifications, vessels), as the Gold SQL does.
Sources, names and checks come from the configuration, so a new client appears without a change here.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import date
from importlib.resources import files
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import DQRuleConfig, FileSourceConfig, LakehouseConfig, PipelineConfig

# ponytail: the page shows the latest rejected rows only; page through them if someone needs them all.
MAX_HELD_ROWS_PER_SOURCE = 50

_TABLE_LABELS = {"verifications": "Verifier", "vessels": "Vessel register"}
_TABLE_ORDER = ["voyages", "verifications", "vessels"]
_WAITING = {"Verification is pending", "No verification received"}
_COLUMN_LABELS = {
    "imo_number": "IMO number",
    "voyage_no": "Voyage number",
    "departure_date": "Departure",
    "arrival_date": "Arrival",
    "distance_nm": "Distance",
    "hfo_t": "Fuel",
    "mgo_t": "Fuel",
    "voyage_status": "Status",
    "verification_status": "Status",
    "verified_co2_t": "CO2",
    "updated_at": "Updated",
}
_UNITS = {"distance_nm": " nm", "hfo_t": " t HFO", "mgo_t": " t MGO", "verified_co2_t": " t CO2"}
_VOYAGE_FIELDS = [
    "imo_number", "voyage_no", "client", "departure_date", "arrival_date", "departure_port", "arrival_port",
    "distance_nm", "fuel_t", "reported_co2_t", "verified_co2_t", "co2_difference_pct",
]  # fmt: skip


def _source_label(pipeline: PipelineConfig) -> str:
    fallback = pipeline.name.removesuffix("_voyages").replace("_", " ").title()
    return _TABLE_LABELS.get(pipeline.silver_table, fallback)


def _source_format(pipeline: PipelineConfig) -> str:
    if pipeline.source_type == "batch_json":
        return "Nested JSON" if any("." in path for path in pipeline.column_map.values()) else "JSON file"
    return {"batch_csv": "CSV file", "rest_api": "REST API"}[pipeline.source_type]


def _number(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _day(value: Any) -> date | None:
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def explain_failure(rule: DQRuleConfig, row: dict[str, Any]) -> dict[str, str | None]:
    """Give the value that failed a check, and the reason in plain words."""
    column = rule.column or (rule.columns or [""])[0]
    value = row.get(column)
    label = _COLUMN_LABELS.get(column, column.replace("_", " ").capitalize())
    if value is None or str(value).strip() == "":
        return {"value": None, "reason": f"{label} is missing"}

    shown = str(value)
    if rule.type == "range":
        number = _number(value)
        if number is None:
            return {"value": shown, "reason": f"{label} is not a number"}
        unit = _UNITS.get(column, "")
        shown = f"{number:,.10g}".replace("-", "−") + unit
        if rule.min is not None and number < rule.min:
            reason = f"{label} cannot be below " + ("zero" if rule.min == 0 else f"{rule.min:,.10g}{unit}")
        else:
            reason = f"{label} cannot be above {rule.max:,.10g}{unit}"
    elif rule.type == "regex":
        reason = "IMO number needs 7 digits" if column == "imo_number" else f"{label} has the wrong format"
    elif rule.type == "allowed_values":
        reason = f"Unknown {label.lower()}"
    elif rule.type == "type_check":
        reason = f"{label} is not a {rule.target_type}"
    elif rule.type == "freshness":
        day = _day(value)
        if day is None:
            reason = f"{label} is not a date"
        else:
            shown = f"{day.day} {day:%b %Y}"
            reason = f"{label} in the future" if day > date.today() else f"{label} too long ago"
    else:
        reason = f"{label} is repeated"
    return {"value": shown, "reason": reason}


def _source_fields(row: dict[str, Any], column_map: dict[str, str]) -> Iterator[dict[str, str]]:
    """List a raw row's own field names and values next to the shared names, as Silver maps them."""
    shared_names = {path: shared for shared, path in column_map.items()}
    mapped_roots = {path.split(".")[0] for path in column_map.values()}

    def walk(node: dict[str, Any], prefix: str = "") -> Iterator[dict[str, str]]:
        for key, value in node.items():
            path = prefix + key
            if isinstance(value, dict):
                yield from walk(value, f"{path}.")
            elif path in shared_names:
                yield {"name": path, "value": str(value), "shared": shared_names[path]}
            elif not path.startswith("_") and path.split(".")[0] not in mapped_roots:
                yield {"name": path, "value": str(value), "shared": path}

    return walk(row)


def _rows(df: DataFrame) -> list[dict[str, Any]]:
    return [json.loads(row) for row in df.toJSON().collect()]


def collect_dashboard_data(
    spark: SparkSession, config: LakehouseConfig, base_dir: Path | None = None
) -> dict[str, Any]:
    """Read the report, run log, rejected and raw tables into one JSON-friendly dictionary."""

    def table(layer: str, name: str) -> DataFrame | None:
        path = config.lakehouse.table_path(layer, name, base_dir)
        return spark.read.format("delta").load(path) if DeltaTable.isDeltaTable(spark, path) else None

    fact, review = table("gold", "fact_voyages"), table("gold", "report_voyages_to_review")
    register, audit = table("gold", "dim_vessel"), table("ops", "pipeline_run_audit")
    voyages = _rows(fact) if fact is not None else []
    if not voyages or review is None or register is None or audit is None:
        root = config.lakehouse.table_path("gold", "fact_voyages", base_dir)
        raise FileNotFoundError(f"No voyage reports found at {root}. Run 'lakehouse demo' or 'lakehouse run' first.")

    voyages.sort(key=lambda v: (v["imo_number"], v["voyage_no"]))
    reasons = {(r["imo_number"], r["voyage_no"]): r["reason"] for r in _rows(review)}
    sailing = {v["imo_number"] for v in voyages}
    vessels = _rows(register)
    runs = _rows(audit.filter("layer = 'silver' AND status = 'SUCCESS'").orderBy("recorded_at"))

    sources = []
    enabled = [p for p in config.pipelines if p.enabled and p.silver_table in _TABLE_ORDER]
    for p in sorted(enabled, key=lambda p: _TABLE_ORDER.index(p.silver_table)):
        own_runs = [r for r in runs if r["pipeline_name"] == p.name]
        details = [json.loads(r.get("details_json") or "{}") for r in own_runs]
        caught = {name for d in details for name in d.get("failed_rules", {})}
        rules = {r.name: r for r in p.dq_rules}

        quarantine = table("silver", f"{p.name}_quarantine")
        held = []
        if quarantine is not None:
            latest = quarantine.orderBy(F.col("_quarantined_at").desc(), "voyage_no" if "voyage_no" in quarantine.columns else "imo_number")
            for row in _rows(latest.limit(MAX_HELD_ROWS_PER_SOURCE)):
                failed = [rules[name] for name in row["_dq_failed_rules"] if name in rules]
                held.append(
                    {k: row.get(k) for k in ("imo_number", "voyage_no", "departure_port", "arrival_port")}
                    | {"failures": [explain_failure(rule, row) for rule in failed]}
                )

        # One raw row per client: its earliest accepted voyage, exactly as it was sent.
        fields: list[dict[str, str]] = []
        accepted = [v for v in voyages if v.get("source_name") == p.name]
        bronze = table("bronze", p.bronze_table)
        if accepted and bronze is not None:
            first = min(accepted, key=lambda v: (v.get("departure_date") or "9999", v["imo_number"]))
            for key in ("imo_number", "voyage_no"):
                bronze = bronze.filter(F.col(p.column_map.get(key, key)).cast("string") == first[key])
            sample = _rows(bronze.orderBy("_ingested_at").limit(1))
            fields = list(_source_fields(sample[0], p.column_map)) if sample else []

        sources.append(
            {
                "label": _source_label(p),
                "format": _source_format(p),
                "table": p.silver_table,
                "read": sum(r["records_read"] for r in own_runs),
                "accepted": sum(r["records_written"] for r in own_runs),
                "repeats": sum(r["records_deduplicated"] for r in own_runs),
                "rejected": sum(r["records_quarantined"] for r in own_runs),
                "new_columns": list(dict.fromkeys(c for d in details for c in d.get("evolved_columns", []))),
                "checks": [{"name": r.name.replace("_", " "), "caught": r.name in caught} for r in p.dq_rules],
                "held": held,
                "fields": fields,
            }
        )

    verifications = table("silver", "verifications")
    return {
        "sample": any(
            isinstance(p.source, FileSourceConfig) and "data/sample" in p.source.path for p in config.pipelines
        ),
        "loads": len({r["run_id"] for r in runs}),
        "sources": sources,
        "rows_in": {
            "voyages": len(voyages),
            "verifications": verifications.count() if verifications is not None else 0,
            "vessels": len(vessels),
        },
        "vessels": {
            v["imo_number"]: {"name": v["vessel_name"], "client": v["client"], "type": v.get("vessel_type"), "deadweight_t": v.get("deadweight_t")}
            for v in vessels
            if v["imo_number"] in sailing
        },
        "voyages": [_voyage(v, reasons.get((v["imo_number"], v["voyage_no"]))) for v in voyages],
    }


def _voyage(row: dict[str, Any], reason: str | None) -> dict[str, Any]:
    status = "ok" if reason is None else "wait" if reason in _WAITING else "bad"
    return {f: row.get(f) for f in _VOYAGE_FIELDS} | {"status": status, "reason": reason}


def render_dashboard(data: dict[str, Any]) -> str:
    """Put the data into the page. `<` is escaped so a client's text cannot close the script tag."""
    template = files("lakehouse").joinpath("dashboard.html").read_text(encoding="utf-8")
    return template.replace("/*DATA*/null", json.dumps(data).replace("<", "\\u003c"))


def write_dashboard(
    spark: SparkSession, config: LakehouseConfig, output: Path, base_dir: Path | None = None
) -> Path:
    page = render_dashboard(collect_dashboard_data(spark, config, base_dir))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(page, encoding="utf-8")
    return output
