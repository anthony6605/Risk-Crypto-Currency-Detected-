{{
    config(
        materialized='incremental',
        unique_key=['base_asset', 'hour_start'],
        incremental_strategy='delete+insert'
    )
}}
-- One row per coin per hour: the last risk score computed in that hour.
-- Keeps history forever, even though live_risk_history is only retained for 30 days.
with history as (
    select * from {{ ref('stg_live_risk_history') }}
    {% if is_incremental() %}
    -- Rebuild the latest hour already in the table (it may have been partial) and everything after it
    -- (everything, if the first build ran before any coin was scored and left the table empty)
    where computed_at >= (select coalesce(max(hour_start), '-infinity') from {{ this }})
    {% endif %}
),
ranked as (
    select
        *,
        date_trunc('hour', computed_at, 'UTC') as hour_start,
        row_number() over (
            partition by base_asset, date_trunc('hour', computed_at, 'UTC')
            order by computed_at desc
        ) as row_in_hour
    from history
)
select
    base_asset,
    hour_start,
    computed_at as scored_at,
    price,
    return_24h,
    vol_1h,
    vol_24h,
    max_drawdown_24h,
    risk_score,
    risk_level,
    {{ risk_level_rank('risk_level') }} as risk_level_rank,
    main_driver
from ranked
where row_in_hour = 1
