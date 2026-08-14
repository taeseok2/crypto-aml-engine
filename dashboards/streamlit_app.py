# dashboards/streamlit_app.py
"""Analyst console for the Crypto AML & Data Quality Engine.

Tabs:
  * Case Queue     : wallets ordered by risk score, filterable, with rule tags
  * Audit Log      : quarantined records by rule and severity
  * Reconciliation : zero-loss control history per batch

Run:  streamlit run dashboards/streamlit_app.py
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

DB_PATH = os.environ.get("AML_DB_PATH", "data/aml.duckdb")

st.set_page_config(page_title="Crypto AML & DQ Engine", page_icon="?", layout="wide")


@st.cache_resource
def get_connection(db_path: str) -> duckdb.DuckDBPyConnection:
    """Read-only handle so the console can never mutate the warehouse."""
    return duckdb.connect(db_path, read_only=True)


@st.cache_data(ttl=60)
def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    return get_connection(DB_PATH).execute(sql, list(params)).df()


def render_kpis() -> None:
    """Total processed volume, exception rate, high-risk count, control status."""
    kpis = query(
        """
        SELECT
            (SELECT COUNT(*)                        FROM transactions)          AS clean_tx,
            (SELECT COALESCE(SUM(amount_usd), 0)    FROM transactions)          AS volume_usd,
            (SELECT COALESCE(SUM(source_row_count), 0) FROM audit_batch)        AS source_rows,
            (SELECT COUNT(DISTINCT record_uid) FROM audit_exceptions WHERE is_quarantined) AS quarantined,
            (SELECT COUNT(*) FROM audit_exceptions WHERE resolved_at IS NULL)   AS open_exceptions,
            (SELECT COUNT(*) FROM v_risk_score WHERE risk_tier IN ('CRITICAL','HIGH')) AS high_risk,
            (SELECT COUNT(*) FROM audit_reconciliation WHERE status = 'FAIL')   AS failed_controls,
            (SELECT COUNT(*) FROM audit_reconciliation)                         AS total_controls
        """
    ).iloc[0]

    source_rows = int(kpis["source_rows"]) or 1
    exception_rate = 100.0 * int(kpis["quarantined"]) / source_rows
    controls = int(kpis["total_controls"]) or 1
    pass_rate = 100.0 * (controls - int(kpis["failed_controls"])) / controls

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Total processed volume", f"${float(kpis['volume_usd']):,.0f}")
    c2.metric("Clean transactions", f"{int(kpis['clean_tx']):,}", f"of {source_rows:,} sourced")
    c3.metric("Reconciliation exception rate", f"{exception_rate:.2f}%",
              f"{int(kpis['quarantined']):,} quarantined", delta_color="inverse")
    c4.metric("High-risk wallets", f"{int(kpis['high_risk']):,}",
              f"{int(kpis['open_exceptions']):,} open findings", delta_color="off")
    c5.metric("Zero-loss control pass rate", f"{pass_rate:.0f}%",
              "balanced" if not int(kpis["failed_controls"]) else f"{int(kpis['failed_controls'])} FAIL",
              delta_color="normal" if not int(kpis["failed_controls"]) else "inverse")


def render_case_queue() -> None:
    st.subheader("Case queue")
    cases = query("SELECT * FROM v_case_queue")
    if cases.empty:
        st.info("No scored wallets yet. Run `python -m src.ingestion --generate` first.")
        return

    f1, f2, f3, f4 = st.columns([2, 2, 2, 3])
    min_score = f1.slider("Minimum risk score", 0, 100, 40, step=5)
    tiers = f2.multiselect("Risk tier", ["CRITICAL", "HIGH", "MEDIUM", "LOW"],
                           default=["CRITICAL", "HIGH", "MEDIUM"])
    rules = f3.multiselect("Rule trigger", ["SANCTIONS", "STRUCTURING", "PASS_THROUGH"])
    wallet_filter = f4.text_input("Wallet address contains", "").strip().lower()

    view = cases[cases["risk_score"] >= min_score]
    if tiers:
        view = view[view["risk_tier"].isin(tiers)]
    for rule in rules:
        view = view[view["rule_tags"].str.contains(rule, na=False)]
    if wallet_filter:
        view = view[view["wallet_address"].str.lower().str.contains(wallet_filter, na=False)]

    st.caption(f"{len(view):,} of {len(cases):,} wallets match the current filter.")
    st.dataframe(
        view[["wallet_address", "risk_score", "risk_tier", "rule_tags", "narrative",
              "volume_usd", "tx_count", "counterparty_count", "last_seen_ts"]],
        use_container_width=True, hide_index=True,
        column_config={
            "wallet_address": st.column_config.TextColumn("Wallet", width="medium"),
            "risk_score": st.column_config.ProgressColumn("Risk score", min_value=0,
                                                          max_value=100, format="%.1f"),
            "risk_tier": st.column_config.TextColumn("Tier", width="small"),
            "rule_tags": st.column_config.TextColumn("Triggers", width="medium"),
            "narrative": st.column_config.TextColumn("Alert narrative", width="large"),
            "volume_usd": st.column_config.NumberColumn("Volume (USD)", format="$%.0f"),
        },
    )
    st.download_button("Export filtered queue (CSV)",
                       view.to_csv(index=False).encode("utf-8"),
                       file_name="aml_case_queue.csv", mime="text/csv")

    selected = st.selectbox("Inspect wallet", ["(none)"] + view["wallet_address"].head(250).tolist())
    if selected == "(none)":
        return

    left, right = st.columns(2)
    with left:
        st.markdown("**Score decomposition**")
        st.dataframe(
            query(
                """
                SELECT score_sanctions, score_structuring, score_pass_through,
                       score_velocity, score_data_quality, risk_score
                FROM v_risk_score WHERE wallet_address = ?
                """, (selected,)
            ).T.rename(columns={0: "points"}),
            use_container_width=True,
        )
    with right:
        st.markdown("**Pass-through hops**")
        hops = query(
            """
            SELECT inbound_ts, outbound_ts, dwell_minutes, inbound_usd,
                   outbound_usd, retention_ratio, destination_wallet
            FROM v_pass_through_hops WHERE wallet_address = ?
            ORDER BY outbound_ts DESC LIMIT 25
            """, (selected,)
        )
        st.dataframe(hops, use_container_width=True, hide_index=True) if not hops.empty \
            else st.caption("No rapid pass-through hops for this wallet.")

    st.markdown("**Transaction history**")
    st.dataframe(
        query(
            """
            SELECT tx_ts, direction, counterparty, amount_usd, amount_satoshi, tx_id
            FROM v_wallet_flow WHERE wallet_address = ?
            ORDER BY tx_ts DESC LIMIT 200
            """, (selected,)
        ),
        use_container_width=True, hide_index=True,
    )


def render_audit_log() -> None:
    st.subheader("Audit log inspector")
    summary = query(
        """
        SELECT rule_code, severity,
               COUNT(DISTINCT record_uid) AS records,
               SUM(CASE WHEN is_quarantined THEN 1 ELSE 0 END) AS quarantined,
               ROUND(SUM(COALESCE(amount_usd, 0)), 2) AS usd_withheld,
               MAX(detected_at) AS last_detected
        FROM audit_exceptions
        GROUP BY rule_code, severity
        ORDER BY records DESC
        """
    )
    if summary.empty:
        st.success("No exceptions recorded.")
        return

    left, right = st.columns([1, 2])
    with left:
        st.dataframe(summary, use_container_width=True, hide_index=True)
        st.bar_chart(summary.set_index("rule_code")["records"])
    with right:
        severities = st.multiselect("Severity", ["CRITICAL", "HIGH", "MEDIUM", "LOW"],
                                    default=["CRITICAL", "HIGH"])
        rule_codes = st.multiselect("Rule code", sorted(summary["rule_code"].unique()))
        detail = query(
            """
            SELECT exception_id, batch_id, record_uid, tx_id, wallet_address, rule_code,
                   severity, field_name, field_value, amount_usd, is_quarantined,
                   detected_at, resolved_at
            FROM audit_exceptions ORDER BY detected_at DESC, exception_id DESC LIMIT 5000
            """
        )
        if severities:
            detail = detail[detail["severity"].isin(severities)]
        if rule_codes:
            detail = detail[detail["rule_code"].isin(rule_codes)]
        st.caption(f"{len(detail):,} exception rows")
        st.dataframe(detail, use_container_width=True, hide_index=True)

        chosen = st.selectbox("Replay payload for record",
                              ["(none)"] + detail["record_uid"].head(200).tolist())
        if chosen != "(none)":
            payload = query(
                "SELECT payload_json FROM audit_exceptions WHERE record_uid = ? LIMIT 1", (chosen,)
            )
            st.json(payload.iloc[0]["payload_json"])


def render_reconciliation() -> None:
    st.subheader("Zero-loss reconciliation")
    recon = query(
        """
        SELECT batch_id, status, source_row_count, target_row_count, quarantined_row_count,
               variance_rows, source_sum_usd, target_sum_usd, quarantined_sum_usd,
               variance_usd, exception_rate_pct, failure_reason, checked_at
        FROM audit_reconciliation ORDER BY checked_at DESC LIMIT 200
        """
    )
    if recon.empty:
        st.info("No control runs logged.")
        return
    failures = recon[recon["status"] == "FAIL"]
    if failures.empty:
        st.success("All batches balance: source rows = loaded rows + quarantined rows.")
    else:
        st.error(f"{len(failures)} batch(es) failed the zero-loss control.")
    st.dataframe(recon, use_container_width=True, hide_index=True)


def main() -> None:
    st.title("Crypto AML & Data Quality Analytics Engine")
    st.caption(f"Warehouse: `{DB_PATH}`")

    if not Path(DB_PATH).exists():
        st.warning("Warehouse not found. Build it with `python -m src.ingestion --generate`.")
        st.stop()

    render_kpis()
    st.divider()
    queue_tab, audit_tab, recon_tab = st.tabs(["Case Queue", "Audit Log", "Reconciliation"])
    with queue_tab:
        render_case_queue()
    with audit_tab:
        render_audit_log()
    with recon_tab:
        render_reconciliation()


if __name__ == "__main__":
    main()
