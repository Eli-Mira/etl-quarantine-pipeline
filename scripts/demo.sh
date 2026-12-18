#!/usr/bin/env bash
# End-to-end demo: clean load, incremental upsert, circuit breaker, schema drift, report.
set -euo pipefail

PYTHON="${PYTHON:-.venv/bin/python}"
DB="data/demo.duckdb"
ARTIFACT_DIR="artifacts"

rm -f "$DB" "$DB.wal"
mkdir -p "$ARTIFACT_DIR"

run_case() {
  local expected="$1"
  shift
  echo
  printf '$ %s -m pipeline' "$PYTHON"
  printf ' %q' "$@"
  printf '\n'
  set +e
  "$PYTHON" -m pipeline "$@"
  local code=$?
  set -e
  echo "[exit code: $code; expected: $expected]"
  if [ "$code" -ne "$expected" ]; then
    echo "demo step failed: expected exit code $expected, got $code" >&2
    exit 1
  fi
}

run_case 0 run --source orders_csv --input data/fixtures/orders.csv --db "$DB" --artifact-dir "$ARTIFACT_DIR"
run_case 0 run --source orders_csv --input data/fixtures/orders_incremental.csv --db "$DB" --artifact-dir "$ARTIFACT_DIR"
run_case 2 run --source orders_dirty --input data/fixtures/orders_dirty.csv --db "$DB" --artifact-dir "$ARTIFACT_DIR"
run_case 3 run --source orders_drift --input data/fixtures/orders_missing_currency.csv --db "$DB" --artifact-dir "$ARTIFACT_DIR"
run_case 0 report --latest --db "$DB" --artifact-dir "$ARTIFACT_DIR"

echo
echo "Demo finished. Run artifacts written to $ARTIFACT_DIR/"
