# src/reconciliation.py
"""Zero-loss control: every source row lands in `transactions` or `audit_exceptions`.

The invariant enforced on every batch:

    source_row_count == target_row_count + quarantined_row_count
    source_sum_usd   == target_sum_usd   + quarantined_sum_usd   (+/- $0.01)

A breach means rows were silently dropped or double counted, so the batch is
marked FAIL in `audit_reconciliation` and the CLI exits non-zero.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

import duckdb
import pandas as pd

ROW_TOLERANCE = 0
USD_TOLERANCE = 0.01


class ReconciliationError(RuntimeError):
    """Raised when source totals do not equal loaded plus quarantined totals."""


@dataclass(frozen=True)
class ReconciliationResult:
    """Immutable outcome of one row-count and value control."""

    batch_id: str
    source_row_count: int
    target_row_count: int
    quarantined_row_count: int
    source_sum_usd: float
    target_sum_usd: float
    quarantined_sum_usd: float
    row_tolerance: int = ROW_TOLERANCE
    usd_tolerance: float = USD_TOLERANCE

    @property
    def accounted_row_count(self) -> int:
        return self.target_row_count + self.quarantined_row_count

    @property
    def accounted_sum_usd(self) -> float:
        return round(self.target_sum_usd + self.quarantined_sum_usd, 2)

    @property
    def variance_rows(self) -> int:
        return self.source_row_count - self.accounted_row_count

    @property
    def variance_usd(self) -> float:
        return round(self.source_sum_usd - self.accounted_sum_usd, 2)

    @property
    def exception_rate_pct(self) -> float:
        if self.source_row_count == 0:
            return 0.0
        return round(100.0 * self.quarantined_row_count / self.source_row_count, 2)

    @property
    def row_balanced(self) -> bool:
        return abs(self.variance_rows) <= self.row_tolerance

    @property
    def value_balanced(self) -> bool:
        return abs(self.variance_usd) <= self.usd_tolerance

    @property
    def passed(self) -> bool:
        return self.row_balanced and self.value_balanced

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"

    @property
    def failure_reason(self) -> str | None:
        if self.passed:
            return None
        reasons = []
        if not self.row_balanced:
            reasons.append(f"row variance {self.variance_rows}")
        if not self.value_balanced:
            reasons.append(f"usd variance {self.variance_usd}")
        return "; ".join(reasons)

    def as_row(self) -> dict:
        return {
            "batch_id": self.batch_id,
            "source_row_count": self.source_row_count,
            "target_row_count": self.target_row_count,
            "quarantined_row_count": self.quarantined_row_count,
            "source_sum_usd": self.source_sum_usd,
            "target_sum_usd": self.target_sum_usd,
            "quarantined_sum_usd": self.quarantined_sum_usd,
            "variance_rows": self.variance_rows,
            "variance_usd": self.variance_usd,
            "exception_rate_pct": self.exception_rate_pct,
            "status": self.status,
            "failure_reason": self.failure_reason,
        }


def reconcile(
    batch_id: str,
    source_row_count: int,
    source_sum_usd: float,
    target_row_count: int,
    target_sum_usd: float,
    quarantined_row_count: int = 0,
    quarantined_sum_usd: float = 0.0,
    row_tolerance: int = ROW_TOLERANCE,
    usd_tolerance: float = USD_TOLERANCE,
) -> ReconciliationResult:
    """Pure control function, independent of any warehouse connection."""
    return ReconciliationResult(
        batch_id=batch_id,
        source_row_count=int(source_row_count),
        target_row_count=int(target_row_count),
        quarantined_row_count=int(quarantined_row_count),
        source_sum_usd=round(float(source_sum_usd), 2),
        target_sum_usd=round(float(target_sum_usd), 2),
        quarantined_sum_usd=round(float(quarantined_sum_usd), 2),
        row_tolerance=row_tolerance,
        usd_tolerance=usd_tolerance,
    )


def target_profile(con: duckdb.DuckDBPyConnection, batch_id: str) -> tuple[int, float]:
    """Row count and USD total persisted in `transactions` for a batch."""
    rows, total = con.execute(
        "SELECT COUNT(*), COALESCE(SUM(amount_usd), 0) FROM transactions WHERE batch_id = ?",
        [batch_id],
    ).fetchone()
    return int(rows), round(float(total or 0), 2)


def quarantine_profile(con: duckdb.DuckDBPyConnection, batch_id: str) -> tuple[int, float]:
    """Distinct quarantined transactions and their USD total for a batch.

    A record can breach several rules; deduplicating on `record_uid` keeps the control
    arithmetic honest.
    """
    rows, total = con.execute(
        """
        WITH deduped AS (
            SELECT record_uid, MAX(COALESCE(amount_usd, 0)) AS amount_usd
            FROM audit_exceptions
            WHERE batch_id = ? AND is_quarantined
            GROUP BY record_uid
        )
        SELECT COUNT(*), COALESCE(SUM(amount_usd), 0) FROM deduped
        """,
        [batch_id],
    ).fetchone()
    return int(rows), round(float(total or 0), 2)


def persist(con: duckdb.DuckDBPyConnection, result: ReconciliationResult) -> None:
    """Append the control outcome to the immutable `audit_reconciliation` log."""
    r = result.as_row()
    con.execute(
        """
        INSERT INTO audit_reconciliation (
            batch_id, source_row_count, target_row_count, quarantined_row_count,
            source_sum_usd, target_sum_usd, quarantined_sum_usd,
            variance_rows, variance_usd, exception_rate_pct,
            status, failure_reason, checked_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [r["batch_id"], r["source_row_count"], r["target_row_count"], r["quarantined_row_count"],
         r["source_sum_usd"], r["target_sum_usd"], r["quarantined_sum_usd"],
         r["variance_rows"], r["variance_usd"], r["exception_rate_pct"],
         r["status"], r["failure_reason"], datetime.now(timezone.utc)],
    )


def reconcile_batch(
    con: duckdb.DuckDBPyConnection,
    batch_id: str,
    source_row_count: int,
    source_sum_usd: float,
    persist_result: bool = True,
) -> ReconciliationResult:
    """Run the zero-loss control for a batch against live DuckDB tables."""
    target_rows, target_sum = target_profile(con, batch_id)
    quar_rows, quar_sum = quarantine_profile(con, batch_id)
    result = reconcile(
        batch_id, source_row_count, source_sum_usd,
        target_rows, target_sum, quar_rows, quar_sum,
    )
    if persist_result:
        persist(con, result)
    return result


def assert_zero_loss(result: ReconciliationResult) -> ReconciliationResult:
    """Fail the pipeline loudly when the control does not balance."""
    if not result.passed:
        raise ReconciliationError(
            f"Zero-loss control failed for batch {result.batch_id}: {result.failure_reason}"
        )
    return result


def history(con: duckdb.DuckDBPyConnection, limit: int = 100) -> pd.DataFrame:
    """Recent control results, newest first, for dashboard consumption."""
    return con.execute(
        "SELECT * FROM audit_reconciliation ORDER BY checked_at DESC LIMIT ?", [limit]
    ).df()
