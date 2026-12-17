-- One row per ingestion batch: did the feed land whole, and what was held back and why.
with findings as (
    select
        batch_id,
        count(distinct record_uid) filter (where is_quarantined)   as quarantined_records,
        count(*) filter (where severity in ('CRITICAL', 'HIGH'))   as severe_findings,
        count(*)                                                   as total_findings,
        count(distinct rule_code)                                  as rules_triggered,
        count(*) filter (where resolved_at is null)                as open_findings
    from {{ ref('brz_audit_exceptions') }}
    group by batch_id
),
latest_recon as (
    select *
    from {{ ref('brz_audit_reconciliation') }}
    qualify row_number() over (partition by batch_id order by checked_at desc) = 1
)
select
    b.batch_id,
    b.source_file,
    b.started_at,
    b.completed_at,
    date_diff('second', b.started_at, b.completed_at)  as runtime_seconds,
    b.source_row_count,
    r.target_row_count                                 as loaded_records,
    coalesce(f.quarantined_records, 0)                 as quarantined_records,
    r.exception_rate_pct,
    coalesce(f.severe_findings, 0)                     as severe_findings,
    coalesce(f.total_findings, 0)                      as total_findings,
    coalesce(f.rules_triggered, 0)                     as rules_triggered,
    coalesce(f.open_findings, 0)                       as open_findings,
    r.variance_rows,
    r.variance_usd,
    r.status                                           as reconciliation_status
from {{ ref('brz_audit_batch') }} b
left join latest_recon r on r.batch_id = b.batch_id
left join findings f     on f.batch_id = b.batch_id
