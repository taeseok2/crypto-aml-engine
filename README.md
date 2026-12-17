# Crypto AML & Data Quality Analytics Engine

[![ci](https://github.com/taeseok2/crypto-aml-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/taeseok2/crypto-aml-engine/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![duckdb](https://img.shields.io/badge/warehouse-DuckDB-yellow)
![license](https://img.shields.io/badge/license-MIT-green)

A DuckDB warehouse that turns a raw on-chain transaction feed into a scored AML case
queue, under a zero-loss reconciliation control on every batch. Detection logic lives
in reviewable SQL, not in procedural code.

```
data/landing/transactions.{csv,json}
        |
        v
  ingestion.normalize ......... schema mapping, UTC timestamps, wallet extraction, satoshi to USD
        |
        v
  exception_handler.validate .. 10 data quality rules
        |                    \
   clean rows              exception rows
        |                          |
   transactions            audit_exceptions
        \                         /
         reconciliation.reconcile_batch  -> audit_reconciliation (PASS / FAIL)
                       |
     v_rule_structuring + v_rule_pass_through + sanctioned_wallets
                       |
                  v_risk_score -> v_case_queue -> Streamlit console
```

## Quick start

```bash
pip install -r requirements.txt
python -m src.mock_data                       # 1,000 synthetic records + sanctions list
python -m src.ingestion --db data/aml.duckdb  # ingest, quarantine, load, reconcile
pytest -v                                     # 51 tests
streamlit run dashboards/streamlit_app.py
```

## Reference run

| Metric | Value |
| --- | --- |
| Source records | 1,000 |
| Loaded to `transactions` | 962 |
| Quarantined | 38 (3.80% exception rate) |
| Row variance / USD variance | 0 / $0.00 |
| Structuring wallets flagged (Rule A) | 8 |
| Rapid pass-through hops flagged (Rule B) | 18 |
| Wallets flagged for mandatory sanctions review | 21 |
| HIGH tier cases in the queue | 3 |
| Test suite | 53 passed, 92% coverage on `src` |

`make pipeline test app` runs the same sequence. The CLI exits non-zero if the
zero-loss control fails, so it can gate a scheduler or a CI job directly.

## dbt transformation layer (medallion)

`dbt/` rebuilds the warehouse logic as a dbt Core project on the same DuckDB file, in three layers:

| Layer | Schema | Models | What lives there |
| --- | --- | --- | --- |
| Bronze | `bronze` | 8 views | One typed, renamed view per warehouse table, no business logic |
| Silver | `silver` | 9 views | Directional wallet flow and the detection rules, ported from `sql/02` and `sql/03` |
| Gold | `gold` | 6 tables | `dim_wallet`, `dim_date`, incremental `fct_transactions`, and the marts `mart_wallet_risk_score`, `mart_case_queue`, `mart_batch_data_quality` |

* 66 data tests: unique, not null, accepted values, relationships from the fact to both dimensions, a custom `non_negative` generic test, and 3 singular tests (zero variance reconciliation, fact to bronze row and dollar parity, and row for row parity between `mart_case_queue` and the legacy `v_case_queue` view).
* Enforced model contracts on `dim_wallet` and `fct_transactions`, so a column type change fails the build instead of reaching a dashboard.
* `fct_transactions` is incremental on `ingested_at`, so a rerun only scans new batches.
* Source freshness on `transactions` (warn after 24h, error after 72h).
* Semantic layer: 2 semantic models and 4 governed metrics (transaction count, USD volume, average transaction size, active senders) with `dim_date` as the time spine.

The parity test earned its keep during the port: it caught the legacy risk view choosing a sanctions list name with `ANY_VALUE`, which made the review queue narrative nondeterministic for wallets exposed to more than one list. Both versions now take the highest weight list first.

```bash
pip install -r requirements-dbt.txt
make dbt        # runs the ingestion pipeline, then dbt build
```

CI runs `dbt build --fail-fast` and `dbt source freshness` after the end to end pipeline gate.

---

# Part 1: Technical Data Mapping Specification

## 1.1 Source feed

| Attribute | Value |
| --- | --- |
| Feed name | `crypto_tx_landing` |
| Formats | CSV, JSON (line-delimited variants supported) |
| Grain | One row per transaction leg |
| Volume | 1,000 records per batch (synthetic reference feed) |
| Known defects | Null hashes, mixed epoch units, unparseable timestamps, blank addresses, null/negative amounts, duplicate hashes, null prices |

## 1.2 Field-level mapping

| # | Source field (accepted aliases) | Target column | Type | Transformation | Failure route |
| --- | --- | --- | --- | --- | --- |
| 1 | `tx_hash`, `txhash`, `hash`, `transaction_id` | `tx_id` | `VARCHAR` PK | Trim; if null or blank, assign deterministic UUIDv5 surrogate prefixed `SYN-` | `DQ002` CRITICAL, quarantine |
| 2 | system-generated | `record_uid` | `VARCHAR` UNIQUE | `{batch_id}-{row_ordinal}`; row-level lineage key, unique even when a hash is replayed | n/a |
| 3 | `block_time`, `timestamp`, `block_timestamp`, `ts` | `tx_ts` | `TIMESTAMPTZ` | Epoch unit inferred by magnitude (s / ms / us / ns) or ISO 8601 parsed; cast to UTC | `DQ001` CRITICAL, quarantine |
| 4 | derived from `tx_ts` | `tx_date` | `DATE` | UTC calendar date; partition key for daily controls | inherits `DQ001` |
| 5 | `from_address`, `sender`, `src` | `from_wallet` | `VARCHAR` | Regex extraction from free text (bech32, legacy base58, EVM); EVM lowercased | `DQ003` CRITICAL, quarantine |
| 6 | `to_address`, `receiver`, `dst` | `to_wallet` | `VARCHAR` | Same extraction contract as field 5 | `DQ004` CRITICAL, quarantine |
| 7 | `value_satoshi`, `satoshi`, `amount` | `amount_satoshi` | `BIGINT` | Currency symbols and separators stripped; numeric coercion, no imputation | `DQ005` CRITICAL, quarantine |
| 8 | `btc_price_usd`, `usd_price`, `rate` | `price_usd` | `DECIMAL(18,2)` | Numeric coercion; per-record price, never a global constant | `DQ005` CRITICAL, quarantine |
| 9 | computed | `amount_usd` | `DECIMAL(20,2)` | `amount_satoshi / 100,000,000 * price_usd`, half-up to 2dp | `DQ006` HIGH if `<= 0` |
| 10 | `chain`, `network` | `chain` | `VARCHAR` | Trim, lowercase | `DQ010` LOW, advisory |
| 11 | `source_system`, `feed` | `source_system` | `VARCHAR` | Trim | n/a |
| 12 | system-generated | `batch_id` | `VARCHAR` | UUID4 per run; joins `transactions` to `audit_batch`, `audit_exceptions`, `audit_reconciliation` | n/a |
| 13 | system-generated | `source_file`, `ingested_at` | `VARCHAR`, `TIMESTAMPTZ` | Provenance stamps | n/a |

**Conversion standard.** 1 BTC = 100,000,000 satoshi. USD value is computed at the
record's own price, so a batch spanning a volatile window is not revalued at a single
snapshot rate. Rounding is applied once, at conversion, to two decimals.

## 1.3 Target objects

| Object | Type | Purpose |
| --- | --- | --- |
| `transactions` | table | Curated fact; only records that cleared every quarantine rule |
| `audit_exceptions` | table | Quarantine ledger with replayable JSON payload per finding |
| `sanctioned_wallets` | table | OFAC SDN / UN consolidated / EU FSF reference list |
| `wallet_labels` | table | Attribution overlay (exchange, mixer, bridge, custodian) |
| `audit_batch` | table | Batch header carrying the source-side control totals |
| `audit_reconciliation` | table | Immutable zero-loss control log |
| `ref_threshold`, `ref_risk_weight` | table | Tunable detection thresholds and scoring weights |
| `v_wallet_flow` | view | Directional event stream, one row per wallet per leg |
| `v_structuring_window`, `v_rule_structuring` | view | Rule A window evaluation and wallet-level rollup |
| `v_pass_through_hops`, `v_rule_pass_through` | view | Rule B hop detection and wallet-level rollup |
| `v_risk_score`, `v_case_queue` | view | Weighted score, tier, rule tags, alert narrative |

---

# Part 2: Data Governance Specification

## 2.1 Data quality rule register

| Code | Severity | Field | Assertion | Disposition |
| --- | --- | --- | --- | --- |
| DQ001 | CRITICAL | `tx_ts` | Timestamp null or unparseable | Quarantine |
| DQ002 | CRITICAL | `tx_id` | Transaction hash missing at source | Quarantine |
| DQ003 | CRITICAL | `from_wallet` | Sender hash not extractable | Quarantine |
| DQ004 | CRITICAL | `to_wallet` | Receiver hash not extractable | Quarantine |
| DQ005 | CRITICAL | `amount_usd` | USD conversion failed (null satoshi or price) | Quarantine |
| DQ006 | HIGH | `amount_usd` | Non-positive settled value | Quarantine |
| DQ007 | HIGH | `tx_id` | Duplicate identifier within batch (replay) | Quarantine the replay only |
| DQ008 | MEDIUM | `tx_ts` | Timestamp beyond one hour of clock skew | Quarantine |
| DQ009 | LOW | `from_wallet` | Self-transfer | Load, log advisory |
| DQ010 | LOW | `chain` | Chain attribute missing | Load, log advisory |

A record may breach several rules and produces one `audit_exceptions` row per breach.
Rule evaluation is fault-isolated: a rule that raises is logged and skipped, so a
defective rule degrades coverage rather than halting the batch.

## 2.2 Control framework

| Control | Implementation | Assertion | On breach |
| --- | --- | --- | --- |
| C1 Row completeness | `reconciliation.reconcile_batch` | `source_rows = loaded_rows + quarantined_rows` (tolerance 0) | `FAIL` row logged, exit code 1 |
| C2 Value completeness | same | `source_usd = loaded_usd + quarantined_usd` (tolerance $0.01) | `FAIL` row logged, exit code 1 |
| C3 Quarantine integrity | `exception_handler.validate` | No CRITICAL-flagged record exists in `transactions` | Load blocked |
| C4 Idempotency | `write_transactions` | Re-running a batch cannot duplicate rows | Insert skipped |
| C5 Replayability | `exception_handler.replay` | Every quarantined record is rehydratable from `payload_json` | Remediate and reload |

Reconciliation is exact rather than sampled: exception rows are deduplicated on
`record_uid`, which is why a replayed hash cannot be double counted on one side of the
equation and single counted on the other.

Reference batch: 1,000 sourced, 962 loaded, 38 quarantined, exception rate 3.80%,
row variance 0, USD variance $0.00.

## 2.3 Detection rules

**Rule A: Structuring / Smurfing.** Legs inside the `$9,000-$9,999` band are isolated,
then `COUNT() OVER (PARTITION BY from_wallet ORDER BY tx_ts RANGE BETWEEN INTERVAL 24
HOURS PRECEDING AND CURRENT ROW)` evaluates a continuous rolling window at every
transaction. Three or more legs in any window flags the wallet. `LAG`/`LEAD` supply the
inter-leg intervals for the alert narrative. A rolling `RANGE` frame is used rather than
a calendar-day `GROUP BY` because day-bucketing lets a pattern straddling midnight
escape detection.

**Rule B: Rapid Pass-Through Velocity.** `LAG` over the directional stream pairs each
outbound leg with the inbound leg that immediately preceded it at the same wallet. A hop
is flagged when dwell time is under 15 minutes and the outbound leg retains at least 90%
of the inbound value, the signature of a layering hop rather than a custody position.

Thresholds live in `ref_threshold`. Retuning a rule is an `UPDATE`, not a deployment.

## 2.4 Risk scoring model

| Component | Weight | Saturation |
| --- | --- | --- |
| Sanctioned counterparty | 45 | 75% on any hit, full weight at 3 contacts or $100k exposure |
| Rule A structuring | 25 | 70% of weight at the 3-leg trigger, full weight at 6 legs |
| Rule B pass-through | 20 | 60% of weight at 1 hop, full weight at 3 hops |
| Transaction velocity | 5 | 50 transactions per active day |
| Open data quality findings | 5 | 3 severe findings |

Score is `LEAST(100, sum of components)`. Tiers: `CRITICAL >= 75`, `HIGH >= 50`,
`MEDIUM >= 25`, else `LOW`.

Any direct contact with an active sanctions list also sets `is_mandatory_review`, a
separate boolean that sorts to the top of the case queue. Sanctions exposure is a
regulatory obligation rather than a probabilistic signal, so it is carried as a flag
instead of being force-inflated into the score, which keeps the score an honest
ranking of relative risk. Within sanctioned wallets the component scales with contact
count and dollar exposure, so a single $19k contact does not tie with $250k across
three counterparties. Every component is exposed as its own column in
`v_risk_score`, so an analyst can see exactly which signals produced a score. Weights
are stored in `ref_risk_weight` and are auditable as data.

## 2.5 Ownership and retention

| Domain | Owner | Retention |
| --- | --- | --- |
| Landing feed | Data Engineering | 90 days rolling |
| `transactions` | Data Engineering | 7 years (BSA recordkeeping) |
| `audit_exceptions` | Data Quality | 7 years, resolution notes immutable |
| `audit_reconciliation` | Data Engineering | 7 years, append-only |
| `sanctioned_wallets` | Compliance | Current + full version history |
| Rules and weights | Compliance (approval), Data Engineering (implementation) | Change-logged |

Exceptions are closed through `exception_handler.resolve`, which stamps `resolved_at`
and a resolution note. Nothing is deleted; remediated records are reloaded through the
normal path and re-reconciled.

## 2.6 Test and CI gates

`tests/test_pipeline.py` covers control arithmetic (balanced, row loss, value drift,
tolerance configuration, exception rate), quarantine routing (advisory versus blocking
rules, duplicate replay, fault isolation, payload replay), warehouse integration
(idempotency, silent row loss detection, control persistence), and rule SQL (structuring
detected, 24h boundary respected, pass-through detected, slow and partial forwards
correctly ignored, score bounded 0-100).

GitHub Actions runs ruff, the full suite with an 85% coverage floor on `src`, and an
end-to-end pipeline gate that fails the build if the latest reconciliation is not `PASS`
with zero variance, or if any detection view returns no rows.

## 2.7 Repository layout

| Path | Purpose |
| --- | --- |
| `src/mock_data.py` | Deterministic 1,000-record synthetic feed with planted anomalies |
| `src/ingestion.py` | Normalization, profiling, warehouse loads, pipeline CLI |
| `src/exception_handler.py` | Rule register, quarantine routing, replay, resolution |
| `src/reconciliation.py` | Zero-loss control and audit logging |
| `sql/01_schema.sql` | DDL, reference thresholds, scoring weights |
| `sql/02_anomaly_rules.sql` | Rule A and Rule B window-function detection |
| `sql/03_risk_scoring.sql` | Weighted score, tier, case queue |
| `dashboards/streamlit_app.py` | KPI header, case queue, audit log inspector, reconciliation |
| `tests/test_pipeline.py` | Pytest suite |
| `.github/workflows/ci.yml` | Lint, test, coverage, pipeline gate |

## License

MIT. See `LICENSE`.
