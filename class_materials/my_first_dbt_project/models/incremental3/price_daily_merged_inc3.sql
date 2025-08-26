{{
    config(
        materialized = "incremental",
        incremental_strategy='delete+insert',
        unique_key=['ticker', 'date_kst'],
        tags=["price", "daily", "kr"],
        meta={
            "maturity": "develop",
            "owner": "teamA"
        }
    )
}}

with _source_a as (
    select *
    from {{ source("main", "price_daily1") }}
    where
        date_kst >= CAST('{{ var("end_dt") }}' AS DATE) - INTERVAL '1 DAY'
        and date_kst <= '{{ var("end_dt") }}'
)
, _source_b as (
    select *
    from {{ source("main", "price_daily2") }}
    where
        date_kst >= CAST('{{ var("end_dt") }}' AS DATE) - INTERVAL '1 DAY'
        and date_kst <= '{{ var("end_dt") }}'
)
select
    ticker
    , CAST(date_kst as date) as date_kst
    , median(open) as open
    , median(high) as high
    , median(low) as low
    , median(close) as close
    , median(volume) as volume
from (
    select * from _source_a
    union all
    select * from _source_b
)
where volume != 0
group by
    ticker
    , date_kst
