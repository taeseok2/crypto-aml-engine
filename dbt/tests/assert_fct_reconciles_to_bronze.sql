-- Fails if the fact drops or invents rows or dollars relative to bronze.
with f as (select count(*) as n, sum(amount_usd) as usd from {{ ref('fct_transactions') }}),
     b as (select count(*) as n, sum(amount_usd) as usd from {{ ref('brz_transactions') }})
select f.n as fact_rows, b.n as bronze_rows, f.usd as fact_usd, b.usd as bronze_usd
from f, b
where f.n <> b.n or f.usd <> b.usd
