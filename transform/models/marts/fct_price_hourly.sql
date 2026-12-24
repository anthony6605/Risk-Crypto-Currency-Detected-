{{
    config(
        materialized='incremental',
        unique_key=['base_asset', 'hour_start'],
        incremental_strategy='delete+insert'
    )
}}

with bars as (

    select * from {{ ref('stg_price_bars') }}

    {% if is_incremental() %}
    -- Rebuild the last 7 days, because fill_bar_gaps.py adds bars to past hours, or further back
    -- if dbt hasn't run for longer (everything, if the first build left the table empty).
    -- Bars are kept for 8 days, so every rebuilt hour still has all of its bars.
    where bar_start >= least(
        (select coalesce(max(hour_start), '-infinity') from {{ this }}),
        date_trunc('hour', current_timestamp - interval '7 days', 'UTC')
    )
    {% endif %}

)

select
    base_asset,
    date_trunc('hour', bar_start, 'UTC')                    as hour_start,
    (array_agg(open_price order by bar_start))[1]           as open_price,
    max(high_price)                                         as high_price,
    min(low_price)                                          as low_price,
    (array_agg(close_price order by bar_start desc))[1]     as close_price,
    count(*)                                                as minutes_observed,
    -- One poll every 10 minutes gives about 6 bars an hour; 5 or more counts as complete
    count(*) >= 5                                           as is_complete_hour
from bars
group by 1, 2
