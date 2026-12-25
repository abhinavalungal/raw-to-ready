"""CLI entrypoint for running, inspecting, and demonstrating the RawToReady pipeline."""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from pathlib import Path

from lakehouse.config import load_config
from lakehouse.dashboard import write_dashboard
from lakehouse.maintenance import get_table_history, inspect_delta_log, read_time_travel
from lakehouse.pipeline import PipelineRunReport, run_lakehouse_pipeline
from lakehouse.sources.mock_api import MockVerifierApiServer
from lakehouse.spark import build_spark_session

DASHBOARD_PATH = Path("data/lakehouse/dashboard.html")


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )


def _print_report(report: PipelineRunReport) -> None:
    print(f"\n=== Lakehouse Run Report ({report.run_id}) ===")
    if report.bronze_results:
        print("\n[BRONZE]")
        for r in report.bronze_results:
            status = "SKIPPED" if r.skipped else "OK"
            extra = (
                f"pages={r.api_pages_fetched} retries={r.api_retries}"
                if r.source_type == "rest_api"
                else f"files={len(r.files_ingested)}"
            )
            print(f"  - {r.pipeline_name:<26} {status:<7} read={r.records_read:<4} written={r.records_written:<4} {extra} ({r.duration_seconds:.2f}s)")

    if report.silver_results:
        print("\n[SILVER]")
        for r in report.silver_results:
            status = "SKIPPED" if r.skipped else "OK"
            evolved = f" evolved={r.evolved_columns}" if r.evolved_columns else ""
            print(
                f"  - {r.pipeline_name:<26} {status:<7} read={r.records_read:<4} dedup={r.records_deduplicated:<3} "
                f"valid={r.records_valid:<4} quarantine={r.records_quarantined:<3} "
                f"pass={r.pass_rate_pct:>6.2f}%{evolved} ({r.duration_seconds:.2f}s)"
            )
            if r.failed_rule_counts:
                print(f"      failed_rules: {json.dumps(r.failed_rule_counts, sort_keys=True)}")

    if report.gold_result:
        print("\n[GOLD]")
        for m in report.gold_result.models:
            opt = "OPTIMIZED" if m.optimized else "RAW"
            print(f"  - {m.model_name:<36} rows={m.row_count:<4} {opt:<9} ({m.duration_seconds:.2f}s)")

    print(f"\nTotal duration: {report.total_duration_seconds:.2f}s")


def _cmd_run(args: argparse.Namespace) -> int:
    config_path = Path(args.config).resolve()
    base_dir = config_path.parent.parent if config_path.parent.name == "configs" else config_path.parent
    config = load_config(config_path)

    layers = tuple(args.layers.split(",")) if args.layers else ("bronze", "silver", "gold")
    pipeline_names = [p.strip() for p in args.pipelines.split(",")] if args.pipelines else None
    spark = build_spark_session(auto_merge_schema=config.lakehouse.delta_options.auto_merge)

    api_overrides: dict[str, str] = {}
    mock_server: MockVerifierApiServer | None = None
    try:
        if args.use_mock_api:
            fixture_path = base_dir / "data" / "sample" / "mock_api" / "verifications.json"
            mock_server = MockVerifierApiServer.from_json_file(
                fixture_path,
                inject_transient_faults=not args.no_faults,
            )
            url = mock_server.start()
            api_overrides["verifications"] = url
            logging.getLogger(__name__).info("Started local mock verifier REST API at %s", url)

        report = run_lakehouse_pipeline(
            spark,
            config,
            base_dir=base_dir,
            pipeline_names=pipeline_names,
            layers=layers,
            api_url_overrides=api_overrides,
            optimize_gold=False if args.no_optimize else None,
            full_refresh_silver=args.full_refresh,
        )
        _print_report(report)
    finally:
        if mock_server is not None:
            mock_server.stop()
        spark.stop()
    return 0


def _cmd_demo(args: argparse.Namespace) -> int:
    """Run a clean two-batch interactive demo proving incremental MERGE, schema evolution, DQ quarantine, and Time Travel."""
    config_path = Path(args.config).resolve()
    base_dir = config_path.parent.parent if config_path.parent.name == "configs" else config_path.parent
    config = load_config(config_path)

    staging_root = base_dir / "data" / ".demo_staging"
    lakehouse_root = config.lakehouse.resolve_root(base_dir)
    if args.clean:
        if lakehouse_root.exists():
            shutil.rmtree(lakehouse_root)
        if staging_root.exists():
            shutil.rmtree(staging_root)

    # Copy batch_01 only for Run 1, then add batch_02 for Run 2 to demonstrate true incremental evolution.
    b1_dirs = {
        "vessels": ("batch_01_vessels.csv",),
        "client_a_voyages": ("batch_01_voyages.csv",),
        "client_b_voyages": ("batch_01_voyages.jsonl",),
    }
    b2_dirs = {
        "client_a_voyages": ("batch_02_voyages.csv",),
        "client_b_voyages": ("batch_02_voyages.jsonl",),
    }

    for p in config.pipelines:
        if p.name in b1_dirs:
            dst = staging_root / p.name
            dst.mkdir(parents=True, exist_ok=True)
            src_dir = base_dir / "data" / "sample" / p.name
            for fname in b1_dirs[p.name]:
                shutil.copy2(src_dir / fname, dst / fname)
            p.source = p.source.model_copy(update={"path": str(dst)})

    spark = build_spark_session(auto_merge_schema=True)
    fixture_path = base_dir / "data" / "sample" / "mock_api" / "verifications.json"
    with MockVerifierApiServer.from_json_file(fixture_path, inject_transient_faults=True) as mock_api:
        try:
            print("\n>>> DEMO PHASE 1: Initial Batch Load (batch_01 + paginated REST API with 429/503 retries)")
            r1 = run_lakehouse_pipeline(
                spark,
                config,
                base_dir=base_dir,
                api_url_overrides={"verifications": mock_api.url},
                optimize_gold=False,
            )
            _print_report(r1)

            print("\n>>> DEMO PHASE 2: Incremental Batch Arrival (batch_02 — corrections + NEW columns for mergeSchema)")
            for p_name, files in b2_dirs.items():
                src_dir = base_dir / "data" / "sample" / p_name
                dst = staging_root / p_name
                for fname in files:
                    shutil.copy2(src_dir / fname, dst / fname)

            r2 = run_lakehouse_pipeline(
                spark,
                config,
                base_dir=base_dir,
                api_url_overrides={"verifications": mock_api.url},
            )
            _print_report(r2)

            voyages_path = config.lakehouse.table_path("silver", "voyages", base_dir)
            print("\n>>> DEMO PHASE 3: Delta Lake Time Travel & _delta_log Inspection (silver/voyages)")
            # Each client's merge is its own version: 0 and 1 are the first load, 2 and 3 the second.
            before = read_time_travel(spark, voyages_path, version=1)
            after = read_time_travel(spark, voyages_path, version=3)
            print(f"  After batch 1: {before.count()} rows | cols={len(before.columns)}")
            print(f"  After batch 2: {after.count()} rows | cols={len(after.columns)}")
            print(f"  New columns: {[c for c in after.columns if c not in before.columns]}")

            for model, order in (
                ("report_client_monthly", ("year_month", "client")),
                ("report_vessel_quarterly", ("quarter", "client", "vessel_name")),
                ("report_voyages_to_review", ("client", "vessel_name", "voyage_no")),
            ):
                print(f"\n  {model}:")
                path = config.lakehouse.table_path("gold", model, base_dir)
                spark.read.format("delta").load(path).orderBy(*order).show(20, truncate=False)

            print("  Transaction Log Summary (_delta_log):")
            print(json.dumps(inspect_delta_log(voyages_path), indent=2))

            # Loaded again because the demo above pointed the sources at its staging folder.
            page = write_dashboard(spark, load_config(config_path), base_dir / DASHBOARD_PATH, base_dir)
            print(f"\n  Dashboard: open {page} in a browser")
        finally:
            spark.stop()
            if staging_root.exists():
                shutil.rmtree(staging_root)
    return 0


def _cmd_dashboard(args: argparse.Namespace) -> int:
    config_path = Path(args.config).resolve()
    base_dir = config_path.parent.parent if config_path.parent.name == "configs" else config_path.parent
    output = Path(args.output).resolve() if args.output else base_dir / DASHBOARD_PATH
    spark = build_spark_session()
    try:
        page = write_dashboard(spark, load_config(config_path), output, base_dir)
        print(f"Dashboard: open {page} in a browser")
    except FileNotFoundError as error:
        print(error, file=sys.stderr)
        return 1
    finally:
        spark.stop()
    return 0


def _cmd_history(args: argparse.Namespace) -> int:
    config_path = Path(args.config).resolve()
    base_dir = config_path.parent.parent if config_path.parent.name == "configs" else config_path.parent
    config = load_config(config_path)
    table_path = config.lakehouse.table_path(args.layer, args.table, base_dir)
    spark = build_spark_session()
    try:
        history = get_table_history(spark, table_path, limit=args.limit)
        print(json.dumps(history, indent=2, default=str))
    finally:
        spark.stop()
    return 0


def _cmd_inspect(args: argparse.Namespace) -> int:
    config_path = Path(args.config).resolve()
    base_dir = config_path.parent.parent if config_path.parent.name == "configs" else config_path.parent
    config = load_config(config_path)
    table_path = config.lakehouse.table_path(args.layer, args.table, base_dir)
    print(json.dumps(inspect_delta_log(table_path), indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lakehouse",
        description="RawToReady: turns raw vessel and voyage data into ready-to-use emissions reports (Bronze -> Silver -> Gold)",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable DEBUG logging")
    parser.add_argument("--config", default="configs/pipelines.json", help="Path to pipelines JSON config")

    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run configured pipelines across Bronze/Silver/Gold")
    run_p.add_argument("--layers", default="bronze,silver,gold", help="Comma-separated layers to run")
    run_p.add_argument("--pipelines", default=None, help="Comma-separated pipeline names (default: all enabled)")
    run_p.add_argument("--use-mock-api", action="store_true", help="Start built-in paginated mock verifier REST API")
    run_p.add_argument("--no-faults", action="store_true", help="Disable simulated 429/503 retries in mock API")
    run_p.add_argument("--no-optimize", action="store_true", help="Skip Gold OPTIMIZE/ZORDER compaction")
    run_p.add_argument("--full-refresh", action="store_true", help="Ignore Silver watermarks and reprocess all Bronze rows")
    run_p.set_defaults(func=_cmd_run)

    demo_p = sub.add_parser("demo", help="Run two-batch incremental demo (upserts, schema evolution, Time Travel)")
    demo_p.add_argument("--clean", action="store_true", help="Clear existing data/lakehouse before demo")
    demo_p.set_defaults(func=_cmd_demo)

    dash_p = sub.add_parser("dashboard", help="Write a one-page HTML dashboard from the finished tables")
    dash_p.add_argument("--output", default=None, help=f"Where to save the page (default: {DASHBOARD_PATH.as_posix()})")
    dash_p.set_defaults(func=_cmd_dashboard)

    hist_p = sub.add_parser("history", help="Print DESCRIBE HISTORY for a Delta table")
    hist_p.add_argument("layer", choices=["bronze", "silver", "gold", "ops"])
    hist_p.add_argument("table")
    hist_p.add_argument("--limit", type=int, default=15)
    hist_p.set_defaults(func=_cmd_history)

    insp_p = sub.add_parser("inspect", help="Inspect raw _delta_log JSON commits for a table")
    insp_p.add_argument("layer", choices=["bronze", "silver", "gold", "ops"])
    insp_p.add_argument("table")
    insp_p.set_defaults(func=_cmd_inspect)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.verbose)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
