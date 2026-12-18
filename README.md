# Incremental ETL with Quarantine

Watermark-driven incremental ETL that validates rows against a versioned schema contract, quarantines bad rows, and halts on schema drift or a 5% quarantine-rate circuit breaker.

[![CI](https://github.com/Eli-Mira/etl-quarantine-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Eli-Mira/etl-quarantine-pipeline/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB.svg?logo=python&logoColor=white)](https://www.python.org/)

## Why this exists

Most order feeds eventually contain a negative amount, an unknown currency, or a
missing customer id. Failing the whole batch over one bad row freezes every good
row behind it; dropping bad rows silently leaves nobody able to explain what was
lost. A systemic break is different: if a column disappears or changes type, every
row is suspect and the pipeline must stop loudly instead of quarantining the
entire batch. This repository implements the middle path: persist valid rows, keep
every rejected payload with field-level reasons, and stop only when the batch is
structurally wrong or the rejection rate crosses a configurable threshold.

## What it does

- **Incremental extraction** from local CSV files and paginated HTTP JSON, with a
  pluggable HTTP client, watermark filtering on `updated_at` (strict, with an
  optional lookback overlap for late and equal-timestamp rows), bounded retries,
  exponential backoff, and `429 Retry-After` handling.
- **Strict row validation** with Pydantic v2 (`extra="forbid"`, timezone-aware
  timestamps, bounded `Decimal` amount, `Literal` currency/status, regex ids).
  Valid and invalid rows are partitioned in one pass; invalid rows keep every
  field error as JSON.
- **Idempotent DuckDB load**: valid rows upsert into `orders` by `order_id`;
  rejected rows insert into `quarantine_records` under a deterministic UUID and
  `UNIQUE(run_id, record_hash)`, so replaying the same run id duplicates nothing.
- **Versioned JSON schema contract** (`data/contracts/orders.json`) with drift
  detection before validation: a missing column or dominant type mutation writes
  a `schema_drift_events` row, records status `aborted_schema_drift`, leaves the
  checkpoint untouched, and exits `3`.
- **Quarantine-rate circuit breaker**: when `quarantined / rows_read` is strictly
  greater than the threshold (default 5%) the run loads zero valid rows, still
  commits quarantine rows and advances the checkpoint, records
  `aborted_circuit_breaker`, and exits `2`.
- **Run reports**: `pipeline report --run-id <uuid>` (or `--latest`) rebuilds the
  same summary from `pipeline_runs`, writes `artifacts/<run_id>.json` and
  `artifacts/<run_id>.md`, and prints Markdown.
- **Offline test suite**: 183 tests covering validation boundaries, watermark
  logic, retries and backoff with an injected sleep function, drift, breaker,
  replay idempotency, reporting, and CLI exit codes.

## Architecture

```mermaid
flowchart LR
    IN["CSV file or HTTP JSON"] --> EX["Extract<br/>watermark filter, retries, backoff"]
    EX -->|success| DR["Drift check<br/>vs orders.json contract"]
    EX -->|failure| FR["Persist failed_extraction<br/>checkpoint unchanged, exit 1"]
    DR -->|missing column or type mutation| SD["Persist drift event<br/>checkpoint unchanged, exit 3"]
    DR -->|contract holds| VA["Pydantic v2 row validation"]
    VA -->|valid and invalid rows| BR{"quarantine rate > threshold?"}
    BR -->|yes| CB["Persist quarantine and advance checkpoint<br/>load 0 rows, exit 2"]
    BR -->|no| LD["Upsert valid rows, persist quarantine<br/>advance checkpoint, exit 0"]
    CB --> DB[("DuckDB")]
    LD --> DB
    SD --> DB
    FR --> DB
    DB --> RP["report --run-id / --latest<br/>JSON + Markdown artifacts"]
```

Request path for one `run`:

1. Load `Settings` from environment variables (validated) and the schema contract
   JSON. Bad config or a malformed contract exits `1` before touching data.
2. Resolve the source from `--input`: `http://` or `https://` selects
   `HttpJsonSource` with the standard-library `UrllibClient`; anything else
   selects `CsvSource`. Both read the stored watermark for `--source` and keep
   only rows whose `updated_at` is newer.
3. Detect schema drift over the extracted batch. Missing columns and dominant
   type changes are systemic and abort the run; isolated bad cells fall through
   to row validation.
4. Partition rows with Pydantic. Compute the quarantine rate.
5. If the rate exceeds the threshold, persist rejected rows and the checkpoint,
   load nothing, and exit `2`. Otherwise upsert valid rows, quarantine rejected
   rows, advance the checkpoint to the max of the previous watermark and the
   batch's max `updated_at` (clamped to now plus 5 minutes of allowed clock
   skew), and exit `0`.
6. Persist the run summary in `pipeline_runs` inside the same transaction as the
   data writes, and write JSON/Markdown artifacts.

All writes for a run happen in one DuckDB transaction. Every connection sets
`SET TimeZone='UTC'`.

## Quickstart

Requires Python 3.12+ and `make`. `make install` needs network access to install
dependencies from PyPI; everything after that runs offline.

```bash
git clone https://github.com/Eli-Mira/etl-quarantine-pipeline.git
cd etl-quarantine-pipeline
make install
make test
make lint
make demo
```

`make install` creates `.venv` and installs the package in editable mode with
`pytest` and `ruff`. `make demo` runs the full scenario sequence and checks each
exit code:

```bash
bash scripts/demo.sh
```

Run a single batch with the default fixtures:

```bash
make run
# equivalent to:
.venv/bin/python -m pipeline run \
  --source orders_csv --input data/fixtures/orders.csv
```

Default paths: DuckDB at `data/pipeline.duckdb`, artifacts in `artifacts/`,
contract at `data/contracts/orders.json`.

## API / usage

### CLI

```
python -m pipeline run --source <name> --input <path-or-url> [options]
python -m pipeline report (--run-id <uuid> | --latest) [options]
```

| Option | Applies to | Default | Env var |
| --- | --- | --- | --- |
| `--source` | `run` | required | — |
| `--input` | `run` | required | — |
| `--db` | `run`, `report` | `data/pipeline.duckdb` | `PIPELINE_DB_PATH` |
| `--contract` | `run` | `data/contracts/orders.json` | `PIPELINE_CONTRACT_PATH` |
| `--artifact-dir` | `run`, `report` | `artifacts` | `PIPELINE_ARTIFACT_DIR` |
| `--threshold` | `run` | `0.05` | `PIPELINE_QUARANTINE_THRESHOLD` |
| `--page-size` | `run` | `100` | — |
| `--lookback` | `run` | `0` | `PIPELINE_WATERMARK_LOOKBACK_SECONDS` |
| `--replay-before` | `run` | — | — |
| `--run-id` | `report` | — | — |
| `--latest` | `report` | — | — |

Environment variables are read from the process environment; `.env.example` is
the reference list, not auto-loaded. Additional HTTP/retry settings:
`PIPELINE_MAX_ATTEMPTS` (default `3`), `PIPELINE_BACKOFF_BASE_SECONDS` (`0.5`),
`PIPELINE_BACKOFF_MAX_SECONDS` (`8.0`), `PIPELINE_HTTP_TIMEOUT_SECONDS` (`10.0`).
Invalid values fail fast with `configuration error: ...` and exit `1`.

Exit codes and statuses:

| Exit code | Status | Meaning |
| ---: | --- | --- |
| `0` | `completed` | Valid rows loaded, quarantine under threshold, checkpoint advanced |
| `1` | `failed_extraction` | Extraction failed, or CLI/config/contract error before a run |
| `2` | `aborted_circuit_breaker` | Quarantine rate exceeded threshold; evidence committed, no rows loaded |
| `3` | `aborted_schema_drift` | Missing column or dominant type mutation; checkpoint unchanged |

`run` prints the JSON summary to stdout. A real `make demo` run (timestamps, run
ids, and durations vary per invocation):

```json
{
  "checkpoint_after": "2026-01-10T09:21:00+00:00",
  "checkpoint_before": null,
  "drift_detected": false,
  "drift_events": [],
  "duration_ms": 18,
  "error_message": null,
  "exit_code": 0,
  "filtered_rows": 0,
  "finished_at": "2026-12-18T05:56:34.677343+00:00",
  "loaded_rows": 20,
  "pages_read": 1,
  "quarantine_breakdown": [
    {
      "count": 1,
      "reason": "amount: Input should be greater than 0"
    }
  ],
  "quarantine_rate": 0.047619,
  "quarantined_rows": 1,
  "requests_made": 0,
  "rows_read": 21,
  "run_id": "3c3a7a95-d90d-420c-8eaf-21a1cca69b45",
  "source": "orders_csv",
  "started_at": "2026-12-18T05:56:34.659124+00:00",
  "status": "completed",
  "valid_rows": 20,
  "watermark_clamped": false
}
```

`report` writes the artifacts and prints Markdown. Abbreviated real output for
the dirty batch that trips the breaker:

```markdown
# ETL Run Report

- **Run ID:** `7edf2cc0-f3aa-41c6-bf22-006417aeb9fe`
- **Source:** `orders_dirty`
- **Status:** `aborted_circuit_breaker` (exit code 2)
- **Started:** 2026-12-18T05:56:37.408025+00:00
- **Duration:** 17 ms

## Row accounting

| Metric | Value |
| --- | ---: |
| Rows read | 10 |
| Valid rows | 7 |
| Loaded rows | 0 |
| Quarantined rows | 3 |
| Quarantine rate | 30.00% |
| Pages read | 1 |
| Requests made | 0 |
| Rows filtered by watermark | 0 |

## Checkpoint

- Before: `(none)`
- After: `2026-02-01T09:10:00+00:00`

## Error

`quarantine rate 30.00% exceeded threshold 5.00%`

## Quarantine breakdown

| Rejection reason | Rows |
| --- | ---: |
| amount: Input should be greater than 0 | 1 |
| currency: Input should be 'USD', 'EUR' or 'GBP' | 1 |
| customer_id: String should match pattern '^CUST-\d{4}$' | 1 |
```

Row accounting mixes two kinds of number, on purpose:

- `rows_read`, `valid_rows`, and `quarantined_rows` count rows *processed* by
  validation. `quarantine_rate` is computed from these, so a duplicate bad row
  still counts against the breaker.
- `loaded_rows` counts distinct order keys actually written to `orders`, and the
  quarantine breakdown counts rows actually stored. Identical duplicates inside
  one run therefore collapse: two copies of one order store a single `orders`
  row (`loaded_rows` is 1), and two copies of one rejected payload store a
  single quarantine row under `UNIQUE(run_id, record_hash)`.

`duration_ms` covers extraction, drift detection, validation, and the
breaker/load decision. The persistence transaction and artifact writing happen
after `finished_at`, so they are not included.

### HTTP JSON source

`--input https://host/orders` calls:

```
GET {url}?page=<n>&page_size=<k>[&since=<UTC ISO-8601>]
```

and expects pages shaped like `data/fixtures/http/orders_page1.json`:

```json
{
  "records": [
    {
      "order_id": "ORD-000401",
      "customer_id": "CUST-0001",
      "amount": "25.00",
      "currency": "USD",
      "status": "placed",
      "quantity": "1",
      "updated_at": "2026-05-01T09:01:00Z"
    }
  ],
  "next_page": 2
}
```

Pagination follows `next_page` until `null` (capped at 1000 pages). The client is
a small `HttpClient` protocol, so tests and callers can inject a deterministic
client instead of opening sockets. `pages_read` counts successful pages while
`requests_made` counts every HTTP attempt, including retries.

### Schema contract

`data/contracts/orders.json` declares the table's required columns and types
(`string`, `integer`, `number`, `boolean`, `timestamp`):

```json
{
  "version": 1,
  "table": "orders",
  "required_columns": {
    "order_id": "string",
    "customer_id": "string",
    "amount": "number",
    "currency": "string",
    "status": "string",
    "quantity": "integer",
    "updated_at": "timestamp"
  }
}
```

### DuckDB tables

Required tables:

- `pipeline_checkpoints(source_name PK, last_watermark, last_run_id, updated_at)`
- `quarantine_records(id PK, run_id, source_name, raw_payload JSON,
  rejection_reason, quarantined_at)`

Documented extensions in the same schema:

- `quarantine_records.record_hash` and `UNIQUE(run_id, record_hash)` for
  idempotent quarantine; `id` is `uuid5(fixed_namespace, f"{run_id}:{hash}")`.
- `quarantine_records.field_errors JSON` for machine-readable field issues.
- `orders` for the validated upsert target.
- `pipeline_runs` for run summaries rebuilt by `report`.
- `schema_drift_events` for drift evidence per run.

## Design decisions and trade-offs

The main decision is documented in
[ADR 0001](docs/adr/0001-row-level-quarantine.md): **row-level quarantine with a
batch-level safety valve**.

- **Quarantine instead of batch rejection.** Gained: a few bad rows do not block
  good rows or freeze freshness, and every rejection is inspectable. Given up:
  `orders` may temporarily hold a stale version of a key whose newest row was
  quarantined, and fixing/replaying rejected rows is a manual workflow.
- **Circuit breaker loads zero rows on trip.** Gained: under systemic corruption
  there is no half-loaded batch to reason about, while the evidence (quarantine
  rows, run record, checkpoint) is still committed. Given up: valid rows in that
  batch are not loaded automatically, and advancing the checkpoint means they
  must be replayed explicitly from the input, not via the checkpoint.
- **Schema drift halts before validation and leaves the checkpoint unchanged.**
  Gained: a renamed or dropped column cannot silently quarantine every row or
  coerce garbage into `orders`; the batch can be replayed after the fix. Given
  up: one bad deploy blocks the source until someone updates the contract or
  upstream.
- **Content hashes are scoped to `run_id`.** Gained: replaying a whole run is
  idempotent, and the same bad payload in a later run remains in the audit trail.
  Given up: quarantine grows with each new run that sees the same bad payload.
- **Single-file DuckDB.** Gained: zero external services, fast offline tests, one
  file to back up. Given up: one writer at a time and no horizontal scaling;
  DuckDB is not a multi-writer serving warehouse. `pytz` is kept because
  DuckDB's Python binding imports it when binding `TIMESTAMPTZ` parameters
  (verified: the insert fails with `Required module 'pytz' failed to import`
  when it is unavailable), even though the binding does not declare it.

### Limitations

- Docker image and Compose service were not built or run in the development
  environment because no Docker daemon was available. `Dockerfile` and
  `docker-compose.yml` are provided but unverified there; CI runs lint, tests,
  and the offline demo only.
- The HTTP source is exercised with an injected client in tests and real
  fixtures on disk; no live HTTP server is started in CI, keeping the suite
  network-free.
- There is no automatic repair/re-drive command for quarantined rows, no
  dead-letter retention policy, and no compaction of old quarantine rows.
- The watermark filter is strict (`updated_at > watermark`): a row exactly at
  the checkpoint, or one that arrives late with an older timestamp, is not
  re-read by default and is silently dropped unless re-delivered. `--lookback
  <seconds>` (or `PIPELINE_WATERMARK_LOOKBACK_SECONDS`) widens extraction to
  `checkpoint - lookback`; re-reads are safe because the orders upsert keeps
  the newest row per key and quarantine is unique per `(run_id, record_hash)`.
  Rows filtered exactly at the effective watermark are counted and reported as
  a warning on stderr. The checkpoint itself stays a single timestamp: there is
  no composite `(updated_at, id)` watermark yet, so a row that arrives late
  beyond the lookback window still needs an explicit `--replay-before`.
- A far-future `updated_at` cannot poison the checkpoint: advancement is
  clamped to now plus 5 minutes of clock skew and the summary records
  `watermark_clamped: true`. The row itself is still validated and loaded.
- The CSV source reads the whole file before slicing pages; page counts are
  reported for accounting but do not reduce memory for large CSV files.
- Drift detection compares types over the extracted batch; it does not read a
  schema registry or compare against the physical DuckDB table schema.

## Evaluation / benchmarks

Measured on 2026-12-18 in this repository on Linux (WSL2), Python 3.13.5,
DuckDB 1.5.6, Pydantic 2.14.4, ruff 0.17.8. No latency benchmark is claimed:
timings printed by the demo vary per machine and run and are not treated as
performance results.

Deterministic outcome counts from `make demo` (fixture batch sizes are fixed):

| Step | Input fixture | Rows read | Valid | Loaded | Quarantined | Quarantine rate | Filtered by watermark | Status / exit | Command |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 1 | `orders.csv` | 21 | 20 | 20 | 1 | 4.76% | 0 | `completed` / 0 | `make demo` |
| 2 | `orders_incremental.csv` | 3 | 3 | 3 | 0 | 0.00% | 1 | `completed` / 0 | `make demo` |
| 3 | `orders_dirty.csv` | 10 | 7 | 0 | 3 | 30.00% | 0 | `aborted_circuit_breaker` / 2 | `make demo` |
| 4 | `orders_missing_currency.csv` | 3 | 0 | 0 | 0 | 0.00% | 0 | `aborted_schema_drift` / 3 | `make demo` |
| 5 | — (`report --latest`) | — | — | — | — | — | — | report written | `make demo` |

In step 2 the checkpoint advances from `2026-01-10T09:21:00+00:00` to
`2026-01-10T09:24:00+00:00` after filtering the already-seen `09:10` row. In step
4 the drift event is `column=currency`, `drift_type=missing_column`,
`expected_type=string`.

Test suite measured with `make test` (pytest, offline, no Docker):

| Command | Result |
| --- | --- |
| `make test` | 183 passed in 14.00s |
| `make lint` | `All checks passed!` |

The retry/backoff tests use a fake clock (injected `sleep` callable), and the
HTTP tests use an in-process fake client, so these numbers do not measure real
network latency or provider retry behavior.

## Failure modes

| Failure | Detection | Behavior | Recovery |
| --- | --- | --- | --- |
| Invalid cell in a row (negative amount, unknown currency, bad id, naive timestamp, extra key) | Pydantic v2 row validation | Row written to `quarantine_records` with raw payload, summary reason, field errors, and hash; run continues if rate ≤ threshold | Fix upstream and replay with `--replay-before <ts>` (or `--lookback`); query `quarantine_records` by `run_id` |
| Quarantine rate > threshold | `quarantined_rows / rows_read > PIPELINE_QUARANTINE_THRESHOLD` | Status `aborted_circuit_breaker`, exit `2`; quarantine rows, run record, and advanced checkpoint committed; `loaded_rows=0` | Investigate quarantine breakdown, fix source/systemic issue, replay the batch with `--replay-before <ts>` (the checkpoint already advanced, so a plain rerun filters it out) |
| Missing required column | Contract drift check on extracted batch | Status `aborted_schema_drift`, exit `3`; drift event persisted; checkpoint unchanged; no validation or load | Fix upstream or update `data/contracts/orders.json`, then rerun same input |
| Dominant column type mutation | Contract drift check (majority observed type incompatible with contract) | Same as missing column: exit `3`, drift event persisted, checkpoint unchanged | Fix upstream or version the contract and rerun |
| Isolated wrong-type cell | Contract drift check sees minority type, not dominant | Not drift; row rejected into quarantine by Pydantic | Fix input and replay with `--replay-before <ts>` |
| Malformed / missing `updated_at` | Watermark filter keeps unparseable rows; validation rejects the row | Row quarantined (watermark never uses unparseable timestamps) | Fix row and replay with `--replay-before <ts>` |
| Transient HTTP 5xx, timeout, connection error | `UrllibClient` maps to retryable error | Retries up to `PIPELINE_MAX_ATTEMPTS` with capped exponential backoff; on exhaustion extraction fails | Rerun after upstream recovers; checkpoint unchanged |
| HTTP 429 | Status code and optional `Retry-After` header | Waits `Retry-After` seconds (capped at backoff max) or falls back to backoff, up to max attempts | Rerun after rate limit clears; checkpoint unchanged |
| Non-retryable HTTP 4xx, malformed JSON/page, missing CSV, empty CSV | Extraction error without retry (except retryable classes) | Status `failed_extraction`, exit `1`, run record written, checkpoint unchanged | Fix URL/file/payload and rerun |
| Invalid env var or malformed contract | `Settings.validate`, `SchemaContract.load` | `configuration error: ...` on stderr, exit `1`, no run recorded | Fix env/contract and rerun |
| Replay of the same run id | `ON CONFLICT DO NOTHING` for runs, deterministic quarantine UUID + `UNIQUE(run_id, record_hash)`, orders upsert | No duplicate run, quarantine, or order rows | Safe to rerun |

## Testing

Run everything locally with one command:

```bash
make test
make lint
```

The suite is fully offline and needs no Docker daemon or external services.
DuckDB files are created under pytest's `tmp_path`; HTTP and rate-limit behavior
is tested with fake clients and an injected sleep function.

Coverage by area:

- `tests/test_partition.py` — valid/invalid partitioning, field-error structure,
  boundary values (amount, quantity, currency, status, regex ids, timezone,
  extra fields), deterministic hashing.
- `tests/test_contract.py` — contract loading/validation, missing columns, type
  mutations, isolated bad cells, empty batches, null-only columns.
- `tests/test_store.py` — schema creation, checkpoint read/write, upsert
  idempotency, quarantine idempotency per `(run_id, record_hash)`, drift and run
  records, transaction rollback.
- `tests/test_csv_source.py`, `tests/test_http_source.py`,
  `tests/test_extract_retry.py` — pagination, watermark filtering, BOM handling,
  malformed pages, retryable vs non-retryable errors, 429 `Retry-After`, capped
  exponential backoff with a fake clock.
- `tests/test_runner.py` — end-to-end statuses, exit codes, checkpoint advance and
  hold rules, breaker behavior, drift before validation, replay idempotency,
  extraction failure, artifacts.
- `tests/test_report.py`, `tests/test_cli.py`, `tests/test_config.py` — report
  parity with live runs, Markdown/JSON artifacts, CLI exit codes and errors,
  configuration validation.

Docker and external HTTP services are not required by the tests. Docker itself
is not exercised in CI.

## Project layout

```
etl-quarantine-pipeline/
├── .env.example
├── .github/workflows/ci.yml
├── Dockerfile
├── Makefile
├── LICENSE
├── README.md
├── docker-compose.yml
├── pyproject.toml
├── data/
│   ├── contracts/orders.json
│   └── fixtures/            # CSV, dirty/drift/incremental CSV, HTTP JSON pages
├── docs/adr/0001-row-level-quarantine.md
├── scripts/demo.sh
├── src/
│   ├── extract/             # base, csv_source, http_source, retry
│   ├── validate/            # partition (Pydantic v2 validation)
│   ├── load/                # store (DuckDB schema and transactions)
│   └── pipeline/            # config, contract, models, runner, report, CLI
└── tests/
```

## License

MIT. Copyright (c) 2026 EliMira Builds. See [LICENSE](LICENSE).
