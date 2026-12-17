-- depends_on: {{ ref('mart_case_queue') }}
-- Migration parity: the dbt case queue must match the legacy v_case_queue row for row.
-- Skipped (returns nothing) when the legacy view is not present.
{% set legacy = adapter.get_relation(database=target.database, schema='main', identifier='v_case_queue') %}
{% if legacy %}
(select wallet_address, risk_score, risk_tier, is_mandatory_review, rule_tags, narrative from {{ ref('mart_case_queue') }}
 except
 select wallet_address, risk_score, risk_tier, is_mandatory_review, rule_tags, narrative from {{ legacy }})
union all
(select wallet_address, risk_score, risk_tier, is_mandatory_review, rule_tags, narrative from {{ legacy }}
 except
 select wallet_address, risk_score, risk_tier, is_mandatory_review, rule_tags, narrative from {{ ref('mart_case_queue') }})
{% else %}
select 1 where false
{% endif %}
