# Structure — reconciliation-core

Event-sourced reconciliation engine. Money is always integer minor units (cents); the ledger is append-only and corrections are reversals.

## Module map
| File | Role | Key symbols |
|---|---|---|
| `schema.py` | Domain constants, clock, time/money helpers, SQLite DDL | `KINDS`, `SOURCES`, `SOURCE_SIGN`, `DeterministicClock`, `local_wall_to_utc`, `biz_date_of`, `normalize_minor`, `init_db` |
| `generator.py` | Reproducible synthetic dataset + trap cases | `build_dataset`, `_three_source_events`, `_trap_repeat_charge`, `_trap_real_repurchase`, `NOISE_PLAN` |
| `ingest.py` | Append-only raw events -> ledger postings; reversals | `ingest_events`, `post_reversal`, `check_balance`, `duplicate_log`, `IngestKilled` |
| `reconcile.py` | Group by business key, classify into 5 kinds, batch run | `build_groups`, `attribute`, `run_batch`, `run_all_batches`, `replay_evidence`, `DownstreamUnavailable` |
| `verify.py` | Fault injection, metrics, canonical replay | `fault_injections`, `trap_check`, `dst_check`, `compute_metrics`, `canonical_bytes`, `balance_summary` |
| `run.py` | Orchestrator: generate -> ingest -> reconcile -> verify -> results | `main` |

## Execution flow (`python run.py`)
```
generator.build_dataset
  -> schema.init_db (SQLite)
  -> ingest.ingest_events        # raw_events only; ledger postings derived
  -> reconcile.run_all_batches   # per biz_date, 5-class attribution
  -> verify.fault_injections     # 6 fault scenarios, balance after each
  -> verify.compute_metrics + canonical_bytes
  -> results/metrics.json
```

## Data flow
`raw_events (append-only)` -> `ledger_entries (derived)` -> `settlement_batches` -> `discrepancies` -> `resolutions`.
Idempotency key `(source, external_id)`; duplicates recorded as `duplicate_ignored`, never double-posted.

## Engineering invariants
- `sum(ledger) == sum(raw)` after **every** injected fault.
- Replaying a full batch produces byte-identical output (`canonical_bytes`).
- No float anywhere in the money path; DST transitions covered by dedicated cases.
- 5 discrepancy kinds are exhaustive and mutually exclusive; "unattributable" is a verdict, not a miss.
