# ADR 0001: Row-level quarantine instead of batch rejection

- **Status:** Accepted
- **Date:** 2026-12-18
- **Deciders:** Pipeline maintainers

## Context

Order batches arrive incrementally from CSV files and paginated HTTP JSON. A batch
can contain a small number of bad cells (negative amount, unknown currency,
malformed customer id, naive timestamp) alongside mostly good rows. Two naive
policies are common and both are costly:

1. **Fail the whole batch.** One bad row blocks every good row behind it. The
   checkpoint cannot advance without losing data, so a single upstream typo
   stalls freshness for the entire source until someone fixes and replays it.
2. **Drop bad rows silently.** The pipeline stays green, but nobody can answer
   which records were dropped, why, or re-process them after the upstream fix.

At the same time, some failures are *not* row-level: if the upstream schema
renames or drops a column, or changes a column's dominant type, every row is
misinterpreted. Treating that as row-level rejection would quietly quarantine
the whole batch (or worse, coerce garbage into `orders`). A systemic break must
stop the pipeline loudly.

## Decision

Use **row-level quarantine with a batch-level safety valve**:

- Extract a batch, then run **schema drift detection** against the versioned JSON
  contract (`data/contracts/orders.json`) *before* row validation. Drift events
  (`missing_column`, `type_mutation`) halt the run with status
  `aborted_schema_drift` and exit code `3`, persist the event in
  `schema_drift_events`, and leave the checkpoint unchanged so the batch can be
  replayed after the contract or upstream is fixed.
- Otherwise validate each row independently with Pydantic v2. Valid rows upsert
  into `orders` by `order_id`; invalid rows are written to `quarantine_records`
  with the raw JSON payload, a human-readable `rejection_reason`, field-level
  `field_errors`, and a content hash.
- Make quarantine **idempotent per `(run_id, record_hash)`**. The record hash is
  the first 16 hex characters of SHA-256 over canonical JSON (sorted keys, no
  whitespace), so the same payload in two runs produces two quarantine rows (one
  per run), while replaying the same run does not duplicate anything. The row id
  is deterministic (`uuid5(namespace, f"{run_id}:{hash}")`).
- Guard against systemic data corruption with a **quarantine-rate circuit
  breaker**. If `rows_read > 0` and `quarantined / rows_read` is strictly greater
  than `PIPELINE_QUARANTINE_THRESHOLD` (default 5%), do **not** load the valid
  rows, commit the quarantine rows and advance the watermark (so the bad batch is
  not retried forever), record status `aborted_circuit_breaker`, and exit `2`.
  Loading zero rows on trip is intentional: if 30% of a batch is malformed, a
  partial load can be worse than no load. We still persist the evidence needed
  to diagnose it.

## Consequences

**Gained**

- A handful of bad rows do not block good rows or freeze the watermark.
- Every rejected row keeps its raw payload and field-level reasons, so analysts
  can query quarantine and re-drive records after an upstream fix.
- Replaying the same run id is safe for orders, quarantine, and run summaries.
- Schema breaks stop before validation and leave checkpoints untouched.

**Given up**

- `orders` can be temporarily incomplete for keys whose latest version was
  quarantined; downstream readers may see stale values until quarantine is
  re-processed. This is a deliberate availability-over-completeness trade-off.
- A new `run_id` re-quarantines the same bad payload (history per run), so
  quarantine tables grow with every attempt. Deduplicating across runs was
  deferred to preserve an audit trail.
- Quarantine is not an automatic repair loop. Fixing and replaying rejected rows
  is an operational workflow; this repository only guarantees capture,
  reporting, and idempotent writes.
- The circuit breaker advances the watermark even though no valid rows loaded.
  Recovering those rows requires replaying the source input explicitly
  (`--replay-before <ts>`, or `--lookback` for an overlap window) rather than
  relying on the checkpoint. The rewind is one run only: the stored checkpoint
  never moves backwards, and re-reads are safe because upserts keep the newest
  row per key and quarantine is unique per `(run_id, record_hash)`.

## Alternatives considered

- **Fail the whole batch on any invalid row.** Simplest, but turns one bad cell
  into a pipeline outage and gives operators no per-row record.
- **Drop invalid rows without storage.** Cheapest, but destroys the evidence and
  makes debugging impossible.
- **Quarantine per key instead of per `(run_id, hash)`.** Shrinks the table but
  loses the audit trail of when and how often a record was rejected.
- **Load valid rows even when the breaker trips.** Keeps some freshness, but
  under systemic corruption a partial load is harder to reason about and roll
  back than an aborted load with evidence committed.

## Related

- `src/pipeline/runner.py` — orchestration and exit codes
- `src/pipeline/contract.py` — drift detection
- `src/validate/partition.py` — row partitioning
- `src/load/store.py` — schema, transactions, upsert, quarantine, checkpointing
