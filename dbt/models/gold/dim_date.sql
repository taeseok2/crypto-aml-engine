-- Calendar dimension spanning every transaction date; also the semantic layer time spine.
with bounds as (
    select min(tx_date) as start_date, max(tx_date) as end_date
    from {{ ref('brz_transactions') }}
)
select
    cast(d.date_day as date)                         as date_day,
    cast(strftime(d.date_day, '%Y%m%d') as integer)  as date_key,
    extract(year from d.date_day)                    as year_number,
    extract(month from d.date_day)                   as month_number,
    extract(isodow from d.date_day)                  as iso_day_of_week,
    extract(isodow from d.date_day) in (6, 7)        as is_weekend
from bounds b,
     generate_series(b.start_date::timestamp, b.end_date::timestamp, interval 1 day) as d(date_day)
