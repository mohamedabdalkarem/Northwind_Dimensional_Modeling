{{
    config(
        materialized='view'
    )
}}

select
    date_key,
    date_day
from {{ ref('dim_date_calendar') }}