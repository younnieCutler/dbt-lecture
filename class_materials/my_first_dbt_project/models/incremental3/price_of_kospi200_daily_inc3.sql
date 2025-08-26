{{
    config(
        materialized = "incremental",
        incremental_strategy='delete+insert',
        unique_key=['ticker', 'date_kst'],
        tags=["price", "daily", "kr"]
    )
}}
select
    t1.target_index_name
    , t1.ticker
    , t1.name
    , t1.date_kst
    , t2.open
    , t2.high
    , t2.low
    , t2.close
    , t2.volume
from {{ ref("kospi200_constituents_daily_inc3") }} as t1
left join {{ ref("price_daily_merged_inc3") }} as t2
    on t1.ticker = t2.ticker
    and t1.date_kst = t2.date_kst
where
    t1.date_kst >= CAST('{{ var("end_dt") }}' AS DATE) - INTERVAL '1 DAY'
    and t1.date_kst <= '{{ var("end_dt") }}'
    and t2.date_kst >= CAST('{{ var("end_dt") }}' AS DATE) - INTERVAL '1 DAY'
    and t2.date_kst <= '{{ var("end_dt") }}'