# src/ingestion.py
"""Landing to staging normalization.

Contract:
  1. Map heterogeneous source column names onto the canonical schema.
  2. Normalize Unix epoch (s / ms / us / ns) and ISO 8601 timestamps to UTC.
  3. Extract canonical wallet hashes from noisy free-text address fields.
  4. Convert satoshi to USD at the record's own BTC price.

Nothing is dropped here. Records that fail a transformation carry NULLs forward
and are routed by `exception_handler`, which keeps the reconciliation zero-loss.
"""
from __future__ import annotations

import argparse
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

SATOSHI_PER_BTC = 100_000_000

BTC_BECH32 = re.compile(r"bc1[ac-hj-np-z02-9]{11,71}")
BTC_LEGACY = re.compile(r"[13][a-km-zA-HJ-NP-Z1-9]{25,34}")
EVM_ADDRESS = re.compile(r"0x[a-fA-F0-9]{40}")
_NUMERIC_NOISE = re.compile(r"[^0-9eE.\-+]")

CANONICAL_COLUMNS = [
    "record_uid", "tx_id", "tx_ts", "tx_date", "from_wallet", "to_wallet",
    "amount_satoshi", "price_usd", "amount_usd", "chain", "source_system",
    "batch_id", "source_file", "ingested_at",
]

COLUMN_ALIASES: dict[str, tuple[str, ...]] = {
    "tx_id": ("tx_id", "tx_hash", "txhash", "hash", "transaction_id"),
    "tx_ts": ("tx_ts", "block_time", "block_timestamp", "timestamp", "ts", "created_at"),
    "from_wallet": ("from_wallet", "from_address", "sender", "src_address", "src"),
    "to_wallet": ("to_wallet", "to_address", "receiver", "dst_address", "dst"),
    "amount_satoshi": ("amount_satoshi", "value_satoshi", "satoshi", "value", "amount"),
    "price_usd": ("price_usd", "btc_price_usd", "usd_price", "rate"),
    "chain": ("chain", "network", "blockchain"),
    "source_system": ("source_system", "source", "feed"),
}


@dataclass
class IngestionResult:
    """Profiled batch: the source-side control totals for reconciliation."""

    batch_id: str
    source_file: str
    frame: pd.DataFrame
    source_row_count: int
    source_sum_usd: float
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# --------------------------------------------------------------------------- #
# Warehouse helpers
# --------------------------------------------------------------------------- #
def connect(db_path: str | Path = "data/aml.duckdb", read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection, creating the parent directory when needed."""
    if str(db_path) != ":memory:":
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path), read_only=read_only)


def bootstrap(con: duckdb.DuckDBPyConnection, sql_dir: str | Path = "sql") -> None:
    """Apply every DDL script in lexical order: schema, anomaly rules, scoring."""
    for script in sorted(Path(sql_dir).glob("*.sql")):
        con.execute(script.read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# Field-level transformations
# --------------------------------------------------------------------------- #
def parse_decimal(value: Any) -> float | None:
    """Coerce a dirty numeric field ('1,250.00', '$3.10', '') to float or None."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    cleaned = _NUMERIC_NOISE.sub("", str(value).strip())
    if cleaned in {"", "-", "+", ".", "-.", "+."}:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def normalize_timestamp(value: Any) -> pd.Timestamp:
    """Return a tz-aware UTC Timestamp, or NaT when the value is unusable.

    Epoch unit is inferred from magnitude, so a feed that silently switches from
    seconds to milliseconds does not shift records into 1970 or the year 55000.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NaT
    if isinstance(value, str):
        candidate = value.strip()
        if not candidate:
            return pd.NaT
        if re.fullmatch(r"[\d.\-+eE]+", candidate):
            numeric = parse_decimal(candidate)
            value = numeric if numeric is not None else candidate
        else:
            value = candidate
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        epoch = float(value)
        if epoch <= 0:
            return pd.NaT
        unit = "ns" if epoch >= 1e17 else "us" if epoch >= 1e14 else "ms" if epoch >= 1e11 else "s"
        return pd.to_datetime(epoch, unit=unit, utc=True, errors="coerce")
    return pd.to_datetime(value, utc=True, errors="coerce", format="mixed")


def extract_wallet(value: Any) -> str | None:
    """Pull a canonical wallet hash out of a noisy address field."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    evm = EVM_ADDRESS.search(text)
    if evm:
        return evm.group(0).lower()
    for pattern in (BTC_BECH32, BTC_LEGACY):
        match = pattern.search(text)
        if match:
            return match.group(0)
    return None


def satoshi_to_usd(amount_satoshi: Any, price_usd: Any) -> float | None:
    """Convert satoshi to USD at the supplied BTC price, rounded to cents."""
    satoshi = parse_decimal(amount_satoshi)
    price = parse_decimal(price_usd)
    if satoshi is None or price is None:
        return None
    return round(satoshi / SATOSHI_PER_BTC * price, 2)


def surrogate_tx_id(row: pd.Series) -> str:
    """Deterministic UUIDv5 key for records whose transaction hash is null."""
    seed = "|".join(
        str(row.get(col) or "")
        for col in ("tx_ts", "from_wallet", "to_wallet", "amount_satoshi", "source_system")
    )
    return "SYN-" + uuid.uuid5(uuid.NAMESPACE_URL, seed).hex[:28]


# --------------------------------------------------------------------------- #
# Frame-level normalization
# --------------------------------------------------------------------------- #
def _rename_to_canonical(df: pd.DataFrame) -> pd.DataFrame:
    lowered = {str(c).strip().lower(): c for c in df.columns}
    mapping = {
        lowered[alias]: canonical
        for canonical, aliases in COLUMN_ALIASES.items()
        for alias in aliases
        if alias in lowered
    }
    out = df.rename(columns=mapping)
    out = out.loc[:, ~out.columns.duplicated()]
    for canonical in COLUMN_ALIASES:
        if canonical not in out.columns:
            out[canonical] = None
    return out


def normalize(df: pd.DataFrame, source_file: str = "inline", batch_id: str | None = None) -> pd.DataFrame:
    """Map an arbitrary source frame onto the canonical staging contract."""
    batch_id = batch_id or uuid.uuid4().hex
    out = _rename_to_canonical(df.copy())

    out["tx_ts"] = out["tx_ts"].map(normalize_timestamp)
    out["tx_date"] = out["tx_ts"].dt.date
    out["from_wallet"] = out["from_wallet"].map(extract_wallet)
    out["to_wallet"] = out["to_wallet"].map(extract_wallet)
    out["amount_satoshi"] = out["amount_satoshi"].map(parse_decimal)
    out["price_usd"] = out["price_usd"].map(parse_decimal)
    out["amount_usd"] = [
        # No strict= keyword: zip() gained it in 3.10 and the columns are the same
        # length by construction, so pairing can never be ragged here.
        satoshi_to_usd(s, p) for s, p in zip(out["amount_satoshi"], out["price_usd"])
    ]
    out["chain"] = out["chain"].map(lambda v: str(v).strip().lower() if pd.notna(v) else None)
    out["source_system"] = out["source_system"].map(lambda v: str(v).strip() if pd.notna(v) else None)

    out["tx_id"] = out["tx_id"].map(
        lambda v: str(v).strip() if pd.notna(v) and str(v).strip() else None
    )
    missing = out["tx_id"].isna()
    if missing.any():
        out.loc[missing, "tx_id"] = out.loc[missing].apply(surrogate_tx_id, axis=1)

    out["batch_id"] = batch_id
    # Row-level lineage key. Unlike tx_id it is unique even when the feed replays
    # the same hash twice, so the zero-loss control stays arithmetically exact.
    out["record_uid"] = [f"{batch_id}-{i:08d}" for i in range(len(out))]
    out["source_file"] = source_file
    out["ingested_at"] = datetime.now(timezone.utc)
    return out[CANONICAL_COLUMNS]


def load_landing(path: str | Path) -> pd.DataFrame:
    """Read a landing file (csv, json, jsonl, parquet) without type coercion."""
    path = Path(path)
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return pd.read_csv(path, dtype=str, keep_default_na=True)
    if suffix in {".json", ".jsonl", ".ndjson"}:
        return pd.read_json(path, lines=suffix in {".jsonl", ".ndjson"}, dtype=False)
    if suffix == ".parquet":
        return pd.read_parquet(path)
    raise ValueError(f"Unsupported landing format: {suffix}")


def profile(df: pd.DataFrame, amount_column: str = "amount_usd") -> tuple[int, float]:
    """Return (row_count, summed_usd), the control total for reconciliation."""
    if df.empty:
        return 0, 0.0
    total = pd.to_numeric(df[amount_column], errors="coerce").fillna(0).sum()
    return int(len(df)), round(float(total), 2)


def ingest(path: str | Path, batch_id: str | None = None) -> IngestionResult:
    """Read and normalize one landing file into a profiled batch."""
    frame = normalize(load_landing(path), source_file=str(path), batch_id=batch_id)
    rows, total = profile(frame)
    resolved = str(frame["batch_id"].iloc[0]) if rows else (batch_id or uuid.uuid4().hex)
    return IngestionResult(resolved, str(path), frame, rows, total)


# --------------------------------------------------------------------------- #
# Warehouse loads
# --------------------------------------------------------------------------- #
def register_batch(con: duckdb.DuckDBPyConnection, result: IngestionResult) -> None:
    """Record the batch header so audit tables can join back to the source."""
    con.execute(
        """
        INSERT INTO audit_batch (batch_id, source_file, source_row_count, source_sum_usd, started_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (batch_id) DO NOTHING
        """,
        [result.batch_id, result.source_file, result.source_row_count,
         result.source_sum_usd, result.started_at],
    )


def write_transactions(con: duckdb.DuckDBPyConnection, clean: pd.DataFrame) -> int:
    """Idempotently persist validated rows into the curated `transactions` table."""
    if clean is None or clean.empty:
        return 0
    con.register("stg_clean", clean[CANONICAL_COLUMNS])
    con.execute(
        """
        INSERT INTO transactions BY NAME
        SELECT * FROM stg_clean s
        WHERE NOT EXISTS (SELECT 1 FROM transactions t WHERE t.tx_id = s.tx_id)
        """
    )
    con.unregister("stg_clean")
    return int(len(clean))


def load_sanctions(con: duckdb.DuckDBPyConnection, path: str | Path) -> int:
    """Upsert the sanctions reference list from a CSV extract."""
    sanctions = pd.read_csv(path)
    if sanctions.empty:
        return 0
    con.register("stg_sanctions", sanctions)
    con.execute(
        """
        INSERT INTO sanctioned_wallets BY NAME
        SELECT * FROM stg_sanctions s
        WHERE NOT EXISTS (
            SELECT 1 FROM sanctioned_wallets w WHERE w.wallet_address = s.wallet_address
        )
        """
    )
    con.unregister("stg_sanctions")
    return int(len(sanctions))


def run_pipeline(
    source: str | Path,
    db_path: str | Path = "data/aml.duckdb",
    sql_dir: str | Path = "sql",
    sanctions_path: str | Path | None = None,
    con: duckdb.DuckDBPyConnection | None = None,
):
    """End-to-end batch: ingest -> validate -> quarantine -> load -> reconcile."""
    from src.exception_handler import quarantine, validate
    from src.reconciliation import reconcile_batch

    owns_connection = con is None
    con = con or connect(db_path)
    bootstrap(con, sql_dir)

    if sanctions_path:
        load_sanctions(con, sanctions_path)

    result = ingest(source)
    register_batch(con, result)

    clean, exceptions = validate(result.frame)
    quarantine(con, exceptions)
    write_transactions(con, clean)

    recon = reconcile_batch(con, result.batch_id, result.source_row_count, result.source_sum_usd)
    con.execute("UPDATE audit_batch SET completed_at = ? WHERE batch_id = ?",
                [datetime.now(timezone.utc), result.batch_id])
    if owns_connection and str(db_path) != ":memory:":
        con.close()
    return recon


def main(argv: Sequence[str] | None = None) -> int:
    """CLI: python -m src.ingestion --source data/landing/transactions.csv"""
    parser = argparse.ArgumentParser(description="Crypto AML ingestion pipeline")
    parser.add_argument("--source", default="data/landing/transactions.csv")
    parser.add_argument("--sanctions", default="data/landing/sanctioned_wallets.csv")
    parser.add_argument("--db", default="data/aml.duckdb")
    parser.add_argument("--sql-dir", default="sql")
    parser.add_argument("--generate", action="store_true", help="regenerate the mock landing feed first")
    args = parser.parse_args(argv)

    if args.generate or not Path(args.source).exists():
        from src.mock_data import write_feed

        write_feed(Path(args.source).parent)

    recon = run_pipeline(args.source, args.db, args.sql_dir, args.sanctions)
    print(
        f"batch={recon.batch_id} status={recon.status} "
        f"source={recon.source_row_count} loaded={recon.target_row_count} "
        f"quarantined={recon.quarantined_row_count} "
        f"variance_rows={recon.variance_rows} variance_usd={recon.variance_usd}"
    )
    return 0 if recon.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
