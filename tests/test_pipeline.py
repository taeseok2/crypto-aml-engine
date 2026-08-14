# tests/test_pipeline.py
"""Pytest suite: reconciliation arithmetic, quarantine routing, and rule SQL."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import duckdb
import pandas as pd
import pytest

from src.exception_handler import RULES, evaluate, quarantine, replay, summarize, validate
from src.ingestion import (
    bootstrap,
    extract_wallet,
    ingest,
    load_sanctions,
    normalize,
    normalize_timestamp,
    parse_decimal,
    profile,
    register_batch,
    run_pipeline,
    satoshi_to_usd,
    write_transactions,
)
from src.mock_data import generate, usd_to_satoshi, write_feed
from src.reconciliation import (
    ReconciliationError,
    assert_zero_loss,
    quarantine_profile,
    reconcile,
    reconcile_batch,
    target_profile,
)

WALLET_A = "bc1q" + "a" * 38
WALLET_B = "bc1q" + "c" * 38
WALLET_C = "1" + "K" * 33
BTC_PRICE = 64_000.0


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #
@pytest.fixture()
def con():
    connection = duckdb.connect(":memory:")
    bootstrap(connection, "sql")
    yield connection
    connection.close()


def _raw_row(tx_hash, block_time, src, dst, satoshi, price=BTC_PRICE):
    return {
        "tx_hash": tx_hash, "block_time": block_time,
        "from_address": src, "to_address": dst,
        "value_satoshi": satoshi, "btc_price_usd": price,
        "chain": "bitcoin", "source_system": "unit-test",
    }


@pytest.fixture()
def raw_frame() -> pd.DataFrame:
    """Four records: two clean, one null timestamp, one unparseable sender."""
    return pd.DataFrame([
        _raw_row("h1", "2026-06-01T10:00:00Z", f"addr: {WALLET_A}", WALLET_B, usd_to_satoshi(9_500)),
        _raw_row("h2", 1780329600, WALLET_B, WALLET_C, usd_to_satoshi(9_600)),
        _raw_row("h3", None, WALLET_A, WALLET_C, usd_to_satoshi(9_700)),
        _raw_row("h4", "2026-06-01T12:00:00Z", "unparseable-handle", WALLET_C, usd_to_satoshi(500)),
    ])


@pytest.fixture()
def staged(raw_frame) -> pd.DataFrame:
    return normalize(raw_frame, source_file="unit", batch_id="B-TEST")


# --------------------------------------------------------------------------- #
# Reconciliation: pure control arithmetic
# --------------------------------------------------------------------------- #
def test_balanced_batch_passes():
    result = reconcile("b1", 1000, 250_000.00, 962, 240_000.00, 38, 10_000.00)
    assert result.passed and result.status == "PASS"
    assert result.variance_rows == 0 and result.variance_usd == 0.0
    assert result.failure_reason is None


def test_dropped_rows_fail_the_control():
    result = reconcile("b2", 1000, 250_000.00, 900, 250_000.00, 50, 0.0)
    assert not result.passed
    assert result.variance_rows == 50
    assert "row variance 50" in result.failure_reason


def test_value_drift_fails_even_when_row_counts_balance():
    result = reconcile("b3", 100, 250_000.00, 95, 239_000.00, 5, 10_000.00)
    assert result.row_balanced and not result.value_balanced
    assert result.variance_usd == 1_000.00


def test_sub_cent_drift_is_inside_tolerance():
    assert reconcile("b4", 10, 1000.005, 10, 1000.00, 0, 0.0).passed


def test_tolerance_is_configurable():
    strict = reconcile("b5", 10, 1000.00, 9, 900.00, 0, 0.0)
    lenient = reconcile("b5", 10, 1000.00, 9, 900.00, 0, 0.0, row_tolerance=1, usd_tolerance=100.0)
    assert not strict.passed and lenient.passed


def test_quarantined_rows_close_the_gap():
    without = reconcile("b6", 10, 1000.00, 8, 800.00, 0, 0.0)
    balanced = reconcile("b6", 10, 1000.00, 8, 800.00, 2, 200.00)
    assert not without.passed and balanced.passed
    assert balanced.accounted_row_count == 10


def test_exception_rate_is_reported():
    assert reconcile("b7", 1000, 0.0, 950, 0.0, 50, 0.0).exception_rate_pct == 5.0
    assert reconcile("b7", 0, 0.0, 0, 0.0, 0, 0.0).exception_rate_pct == 0.0


def test_assert_zero_loss_raises_on_failure():
    with pytest.raises(ReconciliationError, match="Zero-loss control failed"):
        assert_zero_loss(reconcile("b8", 5, 100.0, 4, 80.0, 0, 0.0))


def test_empty_batch_is_trivially_balanced():
    assert reconcile("b9", 0, 0.0, 0, 0.0, 0, 0.0).passed


# --------------------------------------------------------------------------- #
# Normalization primitives
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("value,expected", [
    ("2026-06-01T10:00:00Z", "2026-06-01T10:00:00+00:00"),
    (1780329600, "2026-06-01T16:00:00+00:00"),
    (1780329600000, "2026-06-01T16:00:00+00:00"),
    ("1780329600", "2026-06-01T16:00:00+00:00"),
])
def test_epoch_units_normalize_to_the_same_utc_instant(value, expected):
    assert normalize_timestamp(value).isoformat() == expected


@pytest.mark.parametrize("value", [None, "", "   ", "not-a-timestamp", float("nan"), 0])
def test_unusable_timestamps_become_nat(value):
    assert pd.isna(normalize_timestamp(value))


def test_wallet_extraction_from_noisy_field():
    assert extract_wallet(f"wallet={WALLET_A} (hot wallet)") == WALLET_A
    assert extract_wallet(f"  {WALLET_C}  ") == WALLET_C
    assert extract_wallet("0x" + "A" * 40) == "0x" + "a" * 40
    assert extract_wallet("no address here") is None
    assert extract_wallet(None) is None


def test_satoshi_to_usd_rounds_to_cents():
    assert satoshi_to_usd(100_000_000, 64_000) == 64_000.00
    assert satoshi_to_usd(15_468_750, "64,000") == 9_900.00
    assert satoshi_to_usd(None, 64_000) is None
    assert satoshi_to_usd(100, None) is None


def test_parse_decimal_strips_currency_noise():
    assert parse_decimal("$1,250.50") == 1250.50
    assert parse_decimal("") is None


def test_null_hash_receives_a_deterministic_surrogate(raw_frame):
    frame = raw_frame.copy()
    frame.loc[0, "tx_hash"] = None
    first = normalize(frame, batch_id="X")["tx_id"].iloc[0]
    second = normalize(frame, batch_id="Y")["tx_id"].iloc[0]
    assert first.startswith("SYN-") and first == second


def test_profile_returns_row_count_and_control_total(staged):
    rows, total = profile(staged)
    assert rows == 4
    assert total == pytest.approx(29_300.00)


# --------------------------------------------------------------------------- #
# Exception handler: quarantine routing
# --------------------------------------------------------------------------- #
def test_validate_splits_clean_from_quarantined(staged):
    clean, exceptions = validate(staged)
    assert set(clean["tx_id"]) == {"h1", "h2"}
    assert set(exceptions.loc[exceptions["is_quarantined"], "tx_id"]) == {"h3", "h4"}


def test_every_quarantined_record_is_accounted_for(staged):
    clean, exceptions = validate(staged)
    blocked = exceptions.loc[exceptions["is_quarantined"], "record_uid"].nunique()
    assert len(clean) + blocked == len(staged)


def test_advisory_rules_log_without_withholding_the_record():
    frame = normalize(pd.DataFrame([
        _raw_row("h5", "2026-06-01T10:00:00Z", WALLET_A, WALLET_A, usd_to_satoshi(100)),
    ]), batch_id="B-ADVISORY")
    clean, exceptions = validate(frame)
    assert len(clean) == 1                                     # self-transfer still loads
    assert (exceptions["rule_code"] == "DQ009").any()
    assert not exceptions.loc[exceptions["rule_code"] == "DQ009", "is_quarantined"].any()


def test_duplicate_hash_quarantines_only_the_replay():
    frame = normalize(pd.DataFrame([
        _raw_row("dup", "2026-06-01T10:00:00Z", WALLET_A, WALLET_B, usd_to_satoshi(100)),
        _raw_row("dup", "2026-06-01T10:00:00Z", WALLET_A, WALLET_B, usd_to_satoshi(100)),
    ]), batch_id="B-DUP")
    clean, exceptions = validate(frame)
    assert len(clean) == 1
    assert (exceptions["rule_code"] == "DQ007").sum() == 1


def test_a_broken_rule_does_not_abort_evaluation(staged):
    from src.exception_handler import Rule

    exploding = Rule("DQX", "HIGH", "tx_id", "always raises",
                     lambda df: (_ for _ in ()).throw(ValueError("boom")))
    exceptions = evaluate(staged, RULES + (exploding,))
    assert not exceptions.empty
    assert "DQX" not in set(exceptions["rule_code"])


def test_quarantine_writes_to_the_audit_table(con, staged):
    clean, exceptions = validate(staged)
    written = quarantine(con, exceptions)
    stored = con.execute("SELECT COUNT(*) FROM audit_exceptions").fetchone()[0]
    assert written == stored == len(exceptions)


def test_quarantine_is_a_noop_on_an_empty_frame(con):
    assert quarantine(con, pd.DataFrame()) == 0
    assert quarantine(con, None) == 0


def test_quarantined_payloads_are_replayable(con, staged):
    _, exceptions = validate(staged)
    quarantine(con, exceptions)
    replayed = replay(con, "B-TEST")
    assert not replayed.empty
    assert {"tx_id", "from_wallet", "amount_usd"} <= set(replayed.columns)


def test_summarize_rolls_up_by_rule(staged):
    _, exceptions = validate(staged)
    rollup = summarize(exceptions)
    assert {"rule_code", "severity", "records"} <= set(rollup.columns)
    assert rollup["records"].sum() >= 2


# --------------------------------------------------------------------------- #
# Warehouse integration
# --------------------------------------------------------------------------- #
def test_pipeline_is_zero_loss_end_to_end(con, staged):
    rows, total = profile(staged)
    con.execute("INSERT INTO audit_batch VALUES (?, ?, ?, ?, ?, NULL)",
                ["B-TEST", "unit", rows, total, datetime.now(timezone.utc)])
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)

    result = reconcile_batch(con, "B-TEST", rows, total)
    assert result.passed, result.failure_reason
    assert (result.target_row_count, result.quarantined_row_count) == (2, 2)


def test_quarantined_records_never_reach_the_curated_table(con, staged):
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)
    loaded = {r[0] for r in con.execute("SELECT tx_id FROM transactions").fetchall()}
    assert loaded == {"h1", "h2"}
    assert con.execute("SELECT COUNT(*) FROM transactions WHERE amount_usd IS NULL").fetchone()[0] == 0


def test_control_detects_silent_row_loss(con, staged):
    rows, total = profile(staged)
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean.head(1))              # simulate a partial load
    result = reconcile_batch(con, "B-TEST", rows, total)
    assert not result.passed and result.variance_rows == 1


def test_control_result_is_persisted(con, staged):
    rows, total = profile(staged)
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)
    reconcile_batch(con, "B-TEST", rows, total)
    assert con.execute(
        "SELECT status, variance_rows, variance_usd FROM audit_reconciliation WHERE batch_id = 'B-TEST'"
    ).fetchone() == ("PASS", 0, 0.0)


def test_profiles_match_warehouse_state(con, staged):
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)
    assert target_profile(con, "B-TEST") == (2, 19_100.00)
    assert quarantine_profile(con, "B-TEST")[0] == 2


def test_writes_are_idempotent(con, staged):
    clean, _ = validate(staged)
    write_transactions(con, clean)
    write_transactions(con, clean)
    assert con.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == len(clean)


# --------------------------------------------------------------------------- #
# SQL rules
# --------------------------------------------------------------------------- #
def _load(con, frame: pd.DataFrame, batch_id: str):
    staged = normalize(frame, source_file="unit", batch_id=batch_id)
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)
    return staged


def test_rule_a_detects_structuring(con):
    base = datetime(2026, 6, 1, tzinfo=timezone.utc)
    rows = [
        _raw_row(f"s{i}", int((base + timedelta(hours=4 * i)).timestamp()),
                 WALLET_A, WALLET_B, usd_to_satoshi(9_100 + i * 200))
        for i in range(4)
    ]
    rows.append(_raw_row("s-big", int(base.timestamp()), WALLET_C, WALLET_B, usd_to_satoshi(50_000)))
    _load(con, pd.DataFrame(rows), "B-STRUCT")

    hits = con.execute("SELECT wallet_address, peak_window_legs FROM v_rule_structuring").df()
    assert hits["wallet_address"].tolist() == [WALLET_A]       # the $50k wallet is not banded
    assert hits["peak_window_legs"].iloc[0] == 4


def test_rule_a_ignores_legs_spread_beyond_24h(con):
    base = datetime(2026, 6, 1, tzinfo=timezone.utc)
    rows = [
        _raw_row(f"w{i}", int((base + timedelta(days=2 * i)).timestamp()),
                 WALLET_A, WALLET_B, usd_to_satoshi(9_500))
        for i in range(4)
    ]
    _load(con, pd.DataFrame(rows), "B-SPREAD")
    assert con.execute("SELECT COUNT(*) FROM v_rule_structuring").fetchone()[0] == 0


def test_rule_b_detects_rapid_pass_through(con):
    base = datetime(2026, 6, 1, tzinfo=timezone.utc)
    rows = [
        _raw_row("in-1", int(base.timestamp()), WALLET_A, WALLET_B, usd_to_satoshi(100_000)),
        _raw_row("out-1", int((base + timedelta(minutes=7)).timestamp()),
                 WALLET_B, WALLET_C, usd_to_satoshi(97_000)),
    ]
    _load(con, pd.DataFrame(rows), "B-HOP")

    hop = con.execute(
        "SELECT wallet_address, dwell_minutes, retention_ratio FROM v_pass_through_hops"
    ).df()
    assert hop["wallet_address"].tolist() == [WALLET_B]
    assert hop["dwell_minutes"].iloc[0] == 7
    assert hop["retention_ratio"].iloc[0] == pytest.approx(0.97, abs=1e-3)


@pytest.mark.parametrize("delay_minutes,forwarded_usd", [(45, 97_000), (5, 40_000)])
def test_rule_b_ignores_slow_or_partial_forwards(con, delay_minutes, forwarded_usd):
    base = datetime(2026, 6, 1, tzinfo=timezone.utc)
    rows = [
        _raw_row("in-2", int(base.timestamp()), WALLET_A, WALLET_B, usd_to_satoshi(100_000)),
        _raw_row("out-2", int((base + timedelta(minutes=delay_minutes)).timestamp()),
                 WALLET_B, WALLET_C, usd_to_satoshi(forwarded_usd)),
    ]
    _load(con, pd.DataFrame(rows), "B-NOHOP")
    assert con.execute("SELECT COUNT(*) FROM v_pass_through_hops").fetchone()[0] == 0


def test_sanction_hit_drives_the_risk_score_and_flags_mandatory_review(con):
    base = datetime(2026, 6, 1, tzinfo=timezone.utc)
    _load(con, pd.DataFrame([
        _raw_row("sx", int(base.timestamp()), WALLET_A, WALLET_C, usd_to_satoshi(25_000)),
    ]), "B-SANCTION")
    con.execute(
        "INSERT INTO sanctioned_wallets (wallet_address, list_name, is_active) VALUES (?, 'OFAC_SDN', TRUE)",
        [WALLET_C],
    )
    score, tier, escalated, tags = con.execute(
        "SELECT risk_score, risk_tier, is_mandatory_review, rule_tags FROM v_case_queue WHERE wallet_address = ?",
        [WALLET_A],
    ).fetchone()
    assert score >= 33.75                       # 75% of the sanctions weight on any hit
    assert tier in {"MEDIUM", "HIGH", "CRITICAL"}
    assert escalated is True                    # reviewable regardless of where the score lands
    assert "SANCTIONS" in tags


def test_sanction_score_scales_with_exposure(con):
    """Two wallets, one sanctioned contact each, must not tie when exposure differs."""
    base = datetime(2026, 6, 1, tzinfo=timezone.utc)
    small = "bc1q" + "d" * 38
    large = "bc1q" + "e" * 38
    _load(con, pd.DataFrame([
        _raw_row("small", int(base.timestamp()), small, WALLET_C, usd_to_satoshi(5_000)),
        _raw_row("large", int(base.timestamp()), large, WALLET_C, usd_to_satoshi(250_000)),
    ]), "B-EXPOSURE")
    con.execute(
        "INSERT INTO sanctioned_wallets (wallet_address, list_name, is_active) VALUES (?, 'OFAC_SDN', TRUE)",
        [WALLET_C],
    )
    scores = dict(con.execute(
        "SELECT wallet_address, risk_score FROM v_risk_score WHERE wallet_address IN (?, ?)",
        [small, large],
    ).fetchall())
    assert scores[large] > scores[small]


def test_wallets_without_sanction_contact_are_not_escalated(con, staged):
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)
    assert con.execute("SELECT COUNT(*) FROM v_risk_score WHERE is_mandatory_review").fetchone()[0] == 0


def test_risk_score_is_bounded(con, staged):
    clean, exceptions = validate(staged)
    quarantine(con, exceptions)
    write_transactions(con, clean)
    scores = con.execute("SELECT risk_score, risk_tier FROM v_risk_score").df()
    assert scores["risk_score"].between(0, 100).all()
    assert set(scores["risk_tier"]) <= {"CRITICAL", "HIGH", "MEDIUM", "LOW"}


# --------------------------------------------------------------------------- #
# Mock feed and full run
# --------------------------------------------------------------------------- #
def test_mock_feed_is_deterministic_and_exactly_sized():
    first, sanctions, profile_meta = generate()
    second, _, _ = generate()
    assert len(first) == profile_meta.total_records == 1_000
    assert first.equals(second)
    assert len(sanctions) == 6


def test_mock_feed_contains_the_planted_edge_cases():
    tx, _, _ = generate()
    assert tx["tx_hash"].isna().any()
    assert tx["block_time"].isna().any()
    assert (tx["value_satoshi"].fillna(1) <= 0).any()
    assert tx["_scenario"].str.startswith("structuring").any()
    assert tx["_scenario"].str.startswith("pass_through").any()


def test_full_pipeline_run_balances_and_flags(tmp_path):
    paths = write_feed(tmp_path)
    con = duckdb.connect(":memory:")
    bootstrap(con, "sql")
    load_sanctions(con, paths["sanctions"])
    recon = run_pipeline(paths["csv"], sanctions_path=paths["sanctions"], con=con)

    assert recon.passed, recon.failure_reason
    assert recon.source_row_count == 1_000
    assert 0 < recon.quarantined_row_count < 100
    assert con.execute("SELECT COUNT(*) FROM v_rule_structuring").fetchone()[0] >= 5
    assert con.execute("SELECT COUNT(*) FROM v_rule_pass_through").fetchone()[0] >= 5
    assert con.execute("SELECT COUNT(*) FROM v_case_queue WHERE risk_tier = 'HIGH'").fetchone()[0] >= 1
    con.close()


def test_ingest_reads_json_and_csv_identically(tmp_path):
    paths = write_feed(tmp_path)
    csv_result = ingest(paths["csv"])
    json_result = ingest(paths["json"])
    assert csv_result.source_row_count == json_result.source_row_count == 1_000
    assert csv_result.source_sum_usd == pytest.approx(json_result.source_sum_usd, abs=0.05)


def test_register_batch_is_idempotent(con, staged):
    from src.ingestion import IngestionResult

    rows, total = profile(staged)
    result = IngestionResult("B-TEST", "unit", staged, rows, total)
    register_batch(con, result)
    register_batch(con, result)
    assert con.execute("SELECT COUNT(*) FROM audit_batch").fetchone()[0] == 1
