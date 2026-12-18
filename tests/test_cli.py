"""CLI boundary tests: exit codes, stdout JSON/Markdown, artifacts, and errors."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from extract.csv_source import CsvSource
from extract.http_source import HttpJsonSource
from load import store
from pipeline.__main__ import _build_source, main
from pipeline.config import Settings
from tests.conftest import CONTRACT_PATH, FIXTURES, REPO_ROOT


def _common_args(tmp_path: Path) -> list[str]:
    return [
        "--db",
        str(tmp_path / "cli.duckdb"),
        "--contract",
        str(CONTRACT_PATH),
        "--artifact-dir",
        str(tmp_path / "artifacts"),
    ]


def _run_cli(
    capsys: pytest.CaptureFixture[str],
    args: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[int, str, str]:
    monkeypatch.chdir(REPO_ROOT)
    code = main(args)
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_run_clean_fixture_exits_zero_and_prints_json(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    code, out, err = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_csv",
            "--input",
            str(FIXTURES / "orders.csv"),
            *_common_args(tmp_path),
        ],
        monkeypatch,
    )
    assert code == 0
    assert err == ""
    summary = json.loads(out)
    assert summary["status"] == "completed"
    assert summary["exit_code"] == 0
    assert summary["rows_read"] == 21
    assert summary["loaded_rows"] == 20
    assert summary["quarantined_rows"] == 1
    assert summary["source"] == "orders_csv"

    run_id = summary["run_id"]
    json_artifact = tmp_path / "artifacts" / f"{run_id}.json"
    md_artifact = tmp_path / "artifacts" / f"{run_id}.md"
    assert json.loads(json_artifact.read_text(encoding="utf-8")) == summary
    assert "# ETL Run Report" in md_artifact.read_text(encoding="utf-8")

    with store.connect(tmp_path / "cli.duckdb") as conn:
        assert store.count_orders(conn) == 20
        assert store.count_quarantine(conn) == 1
        checkpoint = store.get_checkpoint(conn, "orders_csv")
        assert checkpoint is not None
        assert checkpoint.last_watermark is not None


def test_run_dirty_fixture_exits_two(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    code, out, _ = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_dirty",
            "--input",
            str(FIXTURES / "orders_dirty.csv"),
            *_common_args(tmp_path),
        ],
        monkeypatch,
    )
    assert code == 2
    summary = json.loads(out)
    assert summary["status"] == "aborted_circuit_breaker"
    assert summary["loaded_rows"] == 0
    assert summary["quarantined_rows"] == 3


def test_run_drift_fixture_exits_three(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    code, out, _ = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_drift",
            "--input",
            str(FIXTURES / "orders_missing_currency.csv"),
            *_common_args(tmp_path),
        ],
        monkeypatch,
    )
    assert code == 3
    summary = json.loads(out)
    assert summary["status"] == "aborted_schema_drift"
    assert summary["drift_detected"] is True
    assert summary["drift_events"][0]["column"] == "currency"
    assert summary["drift_events"][0]["drift_type"] == "missing_column"


def test_report_by_run_id_rewrites_artifacts_and_prints_markdown(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    common = _common_args(tmp_path)
    code, out, _ = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_csv",
            "--input",
            str(FIXTURES / "orders.csv"),
            *common,
        ],
        monkeypatch,
    )
    assert code == 0
    run_id = json.loads(out)["run_id"]

    artifact_dir = tmp_path / "artifacts"
    for path in artifact_dir.iterdir():
        path.unlink()

    code, out, err = _run_cli(
        capsys,
        [
            "report",
            "--run-id",
            run_id,
            "--db",
            str(tmp_path / "cli.duckdb"),
            "--artifact-dir",
            str(artifact_dir),
        ],
        monkeypatch,
    )
    assert code == 0
    assert err == ""
    assert out.startswith("# ETL Run Report")
    assert f"**Run ID:** `{run_id}`" in out
    assert "| Loaded rows | 20 |" in out
    assert (artifact_dir / f"{run_id}.json").is_file()
    assert (artifact_dir / f"{run_id}.md").read_text(encoding="utf-8") == out


def test_report_latest_selects_most_recent_run(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    common = _common_args(tmp_path)
    _, first_out, _ = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_csv",
            "--input",
            str(FIXTURES / "orders.csv"),
            *common,
        ],
        monkeypatch,
    )
    first_id = json.loads(first_out)["run_id"]
    _, second_out, _ = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_dirty",
            "--input",
            str(FIXTURES / "orders_dirty.csv"),
            *common,
        ],
        monkeypatch,
    )
    second_id = json.loads(second_out)["run_id"]
    assert first_id != second_id

    code, out, _ = _run_cli(
        capsys,
        [
            "report",
            "--latest",
            "--db",
            str(tmp_path / "cli.duckdb"),
            "--artifact-dir",
            str(tmp_path / "artifacts"),
        ],
        monkeypatch,
    )
    assert code == 0
    assert f"**Run ID:** `{second_id}`" in out


def test_report_errors_return_one(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    db = str(tmp_path / "cli.duckdb")
    code, _, err = _run_cli(capsys, ["report", "--latest", "--db", db], monkeypatch)
    assert code == 1
    assert "no runs recorded" in err

    code, _, err = _run_cli(capsys, ["report", "--db", db], monkeypatch)
    assert code == 1
    assert "requires --run-id or --latest" in err

    code, _, err = _run_cli(capsys, ["report", "--run-id", "not-a-uuid", "--db", db], monkeypatch)
    assert code == 1
    assert "invalid run id" in err

    missing = "00000000-0000-4000-8000-000000000000"
    code, _, err = _run_cli(capsys, ["report", "--run-id", missing, "--db", db], monkeypatch)
    assert code == 1
    assert "no run found" in err


def test_cli_reports_configuration_errors(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    code, _, err = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_csv",
            "--input",
            str(FIXTURES / "orders.csv"),
            "--threshold",
            "2.0",
            "--db",
            str(tmp_path / "cli.duckdb"),
        ],
        monkeypatch,
    )
    assert code == 1
    assert "configuration error" in err

    code, _, err = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_csv",
            "--input",
            str(FIXTURES / "orders.csv"),
            "--contract",
            str(tmp_path / "missing.json"),
            "--db",
            str(tmp_path / "cli.duckdb"),
        ],
        monkeypatch,
    )
    assert code == 1
    assert "configuration error" in err


def test_missing_input_file_is_failed_extraction(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    code, out, _ = _run_cli(
        capsys,
        [
            "run",
            "--source",
            "orders_csv",
            "--input",
            str(tmp_path / "nope.csv"),
            *_common_args(tmp_path),
        ],
        monkeypatch,
    )
    assert code == 1
    summary = json.loads(out)
    assert summary["status"] == "failed_extraction"
    assert summary["exit_code"] == 1
    assert summary["error_message"]


def test_run_replay_before_and_lookback_reread_old_rows(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    common = _common_args(tmp_path)
    input_args = ["--source", "orders_csv", "--input", str(FIXTURES / "orders.csv")]

    code, out, _ = _run_cli(capsys, ["run", *input_args, *common], monkeypatch)
    assert code == 0
    assert json.loads(out)["filtered_rows"] == 0

    # A plain rerun filters every row: all timestamps are at or below the checkpoint.
    code, out, _ = _run_cli(capsys, ["run", *input_args, *common], monkeypatch)
    assert code == 0
    assert json.loads(out)["filtered_rows"] == 21

    # --replay-before re-delivers the input for one run without moving the checkpoint back.
    code, out, _ = _run_cli(
        capsys,
        ["run", *input_args, "--replay-before", "2026-01-01T00:00:00Z", *common],
        monkeypatch,
    )
    assert code == 0
    replayed = json.loads(out)
    assert replayed["filtered_rows"] == 0
    assert replayed["rows_read"] == 21

    # --lookback widens the watermark by the given number of seconds.
    code, out, _ = _run_cli(
        capsys,
        ["run", *input_args, "--lookback", "86400", *common],
        monkeypatch,
    )
    assert code == 0
    assert json.loads(out)["filtered_rows"] == 0


def test_build_source_selects_http_or_csv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings.from_env({})
    http_source = _build_source("https://example.test/orders", "api", settings, 50)
    assert isinstance(http_source, HttpJsonSource)
    assert http_source.name == "api"
    assert http_source.page_size == 50

    csv_source = _build_source(str(tmp_path / "x.csv"), "local", settings, 25)
    assert isinstance(csv_source, CsvSource)
    assert csv_source.path == tmp_path / "x.csv"
    assert csv_source.page_size == 25
