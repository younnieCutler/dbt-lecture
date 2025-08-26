{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['target_index_name', 'ticker', 'date_kst'],
        tags=["daily", "kr"]
    )
}}

select
    target_index_name
    , ticker
    , name
    , cast(date_kst as DATE) as date_kst
from {{ source("main", "index_constituents") }}
where
    target_index_name = '코스피 200'
    and date_kst >= CAST('{{ var("end_dt") }}' AS DATE) - INTERVAL '1 DAY'
    and date_kst <= '{{ var("end_dt") }}'