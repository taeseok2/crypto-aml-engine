# src/exception_handler.py
"""Quarantine engine: invalid records are diverted, never dropped, never fatal.

`validate` splits a normalized frame into (clean, exceptions). Only rules marked
`quarantine=True` withhold a record from the curated table; advisory findings are
logged while the record still loads. Every exception row carries a replayable
JSON payload so remediated records can be reprocessed.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import duckdb
import numpy as np
import pandas as pd

LOGGER = logging.getLogger(__name__)
FUTURE_SKEW = timedelta(hours=1)
SEVERITY_RANK = {"CRITICAL": 3, "HIGH": 2, "MEDIUM": 1, "LOW": 0}

EXCEPTION_COLUMNS = [
    "batch_id", "record_uid", "tx_id", "wallet_address", "rule_code", "severity", "field_name",
    "field_value", "amount_usd", "is_quarantined", "payload_json", "detected_at",
]


@dataclass(frozen=True)
class Rule:
    """One deterministic data quality assertion over the staging frame."""

    code: str
    severity: str
    field_name: str
    description: str
    predicate: Callable[[pd.DataFrame], pd.Series]
    quarantine: bool = True


def _is_null(df: pd.DataFrame, column: str) -> pd.Series:
    return df[column].isna()


RULES: tuple[Rule, ...] = (
    Rule("DQ001", "CRITICAL", "tx_ts", "Timestamp null or unparseable",
         lambda df: _is_null(df, "tx_ts")),
    Rule("DQ002", "CRITICAL", "tx_id", "Transaction hash missing, surrogate key assigned",
         lambda df: df["tx_id"].astype(str).str.startswith("SYN-")),
    Rule("DQ003", "CRITICAL", "from_wallet", "Sender wallet hash not extractable",
         lambda df: _is_null(df, "from_wallet")),
    Rule("DQ004", "CRITICAL", "to_wallet", "Receiver wallet hash not extractable",
         lambda df: _is_null(df, "to_wallet")),
    Rule("DQ005", "CRITICAL", "amount_usd", "USD conversion failed (null satoshi or price)",
         lambda df: _is_null(df, "amount_usd")),
    Rule("DQ006", "HIGH", "amount_usd", "Non-positive settled value",
         lambda df: df["amount_usd"].fillna(1) <= 0),
    Rule("DQ007", "HIGH", "tx_id", "Duplicate transaction identifier within batch",
         lambda df: df["tx_id"].duplicated(keep="first")),
    Rule("DQ008", "MEDIUM", "tx_ts", "Timestamp beyond accepted clock skew",
         lambda df: df["tx_ts"] > pd.Timestamp(datetime.now(timezone.utc) + FUTURE_SKEW)),
    Rule("DQ009", "LOW", "from_wallet", "Self-transfer (sender equals receiver)",
         lambda df: (df["from_wallet"] == df["to_wallet"]) & df["from_wallet"].notna(),
         quarantine=False),
    Rule("DQ010", "LOW", "chain", "Chain attribute missing",
         lambda df: _is_null(df, "chain"), quarantine=False),
)


def _serialize(row: pd.Series, rule: Rule) -> str:
    """Serialize the rejected record so it can be replayed after remediation."""
    safe = {}
    for key, value in row.to_dict().items():
        if value is None or value is pd.NaT or (isinstance(value, float) and np.isnan(value)):
            safe[key] = None
        else:
            safe[key] = str(value)
    return json.dumps({"rule_code": rule.code, "rule": rule.description, "record": safe}, default=str)


def evaluate(df: pd.DataFrame, rules: tuple[Rule, ...] = RULES) -> pd.DataFrame:
    """Apply every rule and return one row per (record, violated rule).

    A failing predicate is logged and skipped: a broken rule must never take the
    pipeline down with it.
    """
    if df is None or df.empty:
        return pd.DataFrame(columns=EXCEPTION_COLUMNS)

    detected_at = datetime.now(timezone.utc)
    records: list[dict] = []
    for rule in rules:
        try:
            mask = rule.predicate(df).fillna(False).astype(bool)
        except Exception as exc:  # defensive: rule bugs degrade, they do not abort
            LOGGER.error("Rule %s failed to evaluate and was skipped: %s", rule.code, exc)
            continue
        if not mask.any():
            continue
        for _, row in df.loc[mask].iterrows():
            value = row.get(rule.field_name)
            amount = row.get("amount_usd")
            records.append({
                "batch_id": row.get("batch_id"),
                "record_uid": row.get("record_uid"),
                "tx_id": row.get("tx_id"),
                "wallet_address": row.get("from_wallet") or row.get("to_wallet"),
                "rule_code": rule.code,
                "severity": rule.severity,
                "field_name": rule.field_name,
                "field_value": None if pd.isna(value) else str(value),
                "amount_usd": None if pd.isna(amount) else float(amount),
                "is_quarantined": rule.quarantine,
                "payload_json": _serialize(row, rule),
                "detected_at": detected_at,
            })
    return pd.DataFrame(records, columns=EXCEPTION_COLUMNS)


def validate(df: pd.DataFrame, rules: tuple[Rule, ...] = RULES) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split a normalized frame into (clean rows, exception rows)."""
    exceptions = evaluate(df, rules)
    if exceptions.empty:
        return df.copy(), exceptions
    blocked = set(exceptions.loc[exceptions["is_quarantined"], "record_uid"])
    clean = df[~df["record_uid"].isin(blocked)].copy()
    return clean, exceptions


def quarantine(con: duckdb.DuckDBPyConnection, exceptions: pd.DataFrame) -> int:
    """Route exception rows into `audit_exceptions`, returning rows written."""
    if exceptions is None or exceptions.empty:
        return 0
    payload = exceptions[EXCEPTION_COLUMNS]
    con.register("stg_exceptions", payload)
    try:
        con.execute(
            f"INSERT INTO audit_exceptions ({', '.join(EXCEPTION_COLUMNS)}) "
            f"SELECT {', '.join(EXCEPTION_COLUMNS)} FROM stg_exceptions"
        )
    finally:
        con.unregister("stg_exceptions")
    return int(len(payload))


def summarize(exceptions: pd.DataFrame) -> pd.DataFrame:
    """Rule-level rollup used by the dashboard audit inspector."""
    if exceptions is None or exceptions.empty:
        return pd.DataFrame(columns=["rule_code", "severity", "records", "quarantined_usd"])
    return (
        exceptions.assign(usd=lambda d: d["amount_usd"].fillna(0))
        .groupby(["rule_code", "severity"], as_index=False)
        .agg(records=("record_uid", "nunique"), quarantined_usd=("usd", "sum"))
        .sort_values("records", ascending=False, ignore_index=True)
    )


def replay(con: duckdb.DuckDBPyConnection, batch_id: str) -> pd.DataFrame:
    """Rehydrate quarantined payloads for remediation and reload."""
    rows = con.execute(
        "SELECT DISTINCT payload_json FROM audit_exceptions WHERE batch_id = ? AND is_quarantined",
        [batch_id],
    ).fetchall()
    return pd.DataFrame([json.loads(r[0])["record"] for r in rows])


def resolve(con: duckdb.DuckDBPyConnection, exception_ids: list[int], note: str) -> int:
    """Close out exceptions after analyst remediation."""
    if not exception_ids:
        return 0
    placeholders = ", ".join("?" for _ in exception_ids)
    con.execute(
        f"UPDATE audit_exceptions SET resolved_at = ?, resolution_note = ? "
        f"WHERE exception_id IN ({placeholders})",
        [datetime.now(timezone.utc), note, *exception_ids],
    )
    return len(exception_ids)
