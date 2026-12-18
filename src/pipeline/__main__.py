"""Command-line entry point: ``python -m pipeline run`` and ``python -m pipeline report``."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import replace
from pathlib import Path

from extract.csv_source import CsvSource
from extract.http_source import HttpJsonSource, UrllibClient
from extract.retry import RetryPolicy
from load import store
from pipeline.config import ConfigError, Settings
from pipeline.contract import ContractError, SchemaContract
from pipeline.report import build_report, render_markdown, write_artifacts
from pipeline.runner import run_pipeline


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pipeline",
        description="Incremental ETL with schema contracts, quarantine, and circuit breaker.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="Extract, validate, quarantine, and load one batch.")
    run.add_argument("--source", required=True, help="Checkpoint key / source name.")
    run.add_argument(
        "--input",
        required=True,
        help="Path to a CSV file, or an http(s):// URL serving paginated JSON.",
    )
    run.add_argument("--db", type=Path, help="DuckDB file (default: PIPELINE_DB_PATH).")
    run.add_argument("--contract", type=Path, help="Schema contract JSON path.")
    run.add_argument("--artifact-dir", type=Path, help="Directory for run reports.")
    run.add_argument("--threshold", type=float, help="Quarantine-rate breaker threshold (0-1].")
    run.add_argument("--page-size", type=int, default=100, help="Rows per page (CSV slicing).")

    report = sub.add_parser("report", help="Render a stored run as JSON and Markdown.")
    report.add_argument("--run-id", help="Run UUID to report on.")
    report.add_argument("--latest", action="store_true", help="Report on the most recent run.")
    report.add_argument("--db", type=Path, help="DuckDB file (default: PIPELINE_DB_PATH).")
    report.add_argument("--artifact-dir", type=Path, help="Directory for run reports.")
    return parser


def _resolve_settings(args: argparse.Namespace) -> Settings:
    settings = Settings.from_env()
    overrides = {}
    if getattr(args, "db", None) is not None:
        overrides["db_path"] = args.db
    if getattr(args, "artifact_dir", None) is not None:
        overrides["artifact_dir"] = args.artifact_dir
    if getattr(args, "contract", None) is not None:
        overrides["contract_path"] = args.contract
    if getattr(args, "threshold", None) is not None:
        overrides["quarantine_threshold"] = args.threshold
    if overrides:
        settings = replace(settings, **overrides)
    settings.validate()
    return settings


def _build_source(input_value: str, source_name: str, settings: Settings, page_size: int):
    if input_value.startswith(("http://", "https://")):
        policy = RetryPolicy(
            max_attempts=settings.max_attempts,
            base_delay_seconds=settings.backoff_base_seconds,
            max_delay_seconds=settings.backoff_max_seconds,
        )
        return HttpJsonSource(
            input_value,
            UrllibClient(),
            page_size=page_size,
            timeout=settings.http_timeout_seconds,
            policy=policy,
            name=source_name,
        )
    return CsvSource(Path(input_value), page_size=page_size, name=source_name)


def _cmd_run(args: argparse.Namespace, settings: Settings) -> int:
    contract = SchemaContract.load(settings.contract_path)
    source = _build_source(args.input, args.source, settings, args.page_size)
    conn = store.connect(settings.db_path)
    try:
        outcome = run_pipeline(
            source,
            source_name=args.source,
            conn=conn,
            settings=settings,
            contract=contract,
        )
    finally:
        conn.close()
    print(json.dumps(outcome.summary, indent=2, sort_keys=True))
    return outcome.exit_code


def _cmd_report(args: argparse.Namespace, settings: Settings) -> int:
    conn = store.connect(settings.db_path)
    try:
        if args.latest:
            resolved = store.latest_run_id(conn)
            if resolved is None:
                print("no runs recorded in database", file=sys.stderr)
                return 1
        elif args.run_id:
            try:
                resolved = uuid.UUID(args.run_id)
            except ValueError:
                print(f"invalid run id: {args.run_id}", file=sys.stderr)
                return 1
        else:
            print("report requires --run-id or --latest", file=sys.stderr)
            return 1
        try:
            summary = build_report(conn, resolved)
        except LookupError as exc:
            print(str(exc), file=sys.stderr)
            return 1
    finally:
        conn.close()
    write_artifacts(summary, settings.artifact_dir)
    print(render_markdown(summary), end="")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        settings = _resolve_settings(args)
        if args.command == "run":
            return _cmd_run(args, settings)
        return _cmd_report(args, settings)
    except (ConfigError, ContractError) as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - top-level guard for the CLI boundary
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
