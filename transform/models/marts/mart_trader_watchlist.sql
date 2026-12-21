-- The trader's watchlist: one row per currently scored coin, with how its risk changed
-- since about 24 hours and 7 days ago. Read by the dashboard, the API and the daily email.
with latest as (
    select * from {{ ref('stg_live_risk') }}
),
hourly as (
    select * from {{ ref('fct_coin_risk_hourly') }}
),
as_of as (
    select max(computed_at) as scored_at from latest
),
-- The last hourly score at or before 24 h ago, but not older than 26 h, so a gap in the
-- stream shows as "no comparison" instead of comparing against a stale score
score_24h as (
    select distinct on (hourly.base_asset)
        hourly.base_asset, hourly.risk_score, hourly.risk_level
    from hourly, as_of
    where hourly.hour_start <= as_of.scored_at - interval '24 hours'
      and hourly.hour_start >  as_of.scored_at - interval '26 hours'
    order by hourly.base_asset, hourly.hour_start desc
),
score_7d as (
    select distinct on (hourly.base_asset)
        hourly.base_asset, hourly.risk_score, hourly.risk_level
    from hourly, as_of
    where hourly.hour_start <= as_of.scored_at - interval '7 days'
      and hourly.hour_start >  as_of.scored_at - interval '7 days 2 hours'
    order by hourly.base_asset, hourly.hour_start desc
)
select
    latest.base_asset,
    coalesce(dim_coin.coin_name, latest.base_asset)            as coin_name,
    coalesce(dim_coin.market_cap_tier, 'unranked')             as market_cap_tier,
    latest.price,
    latest.return_24h,
    latest.vol_24h,
    latest.max_drawdown_24h,
    latest.risk_score,
    latest.risk_level,
    latest.main_driver,
    rank() over (order by latest.risk_score desc)              as risk_rank,
    score_24h.risk_score                                       as risk_score_24h_ago,
    score_24h.risk_level                                       as risk_level_24h_ago,
    round((latest.risk_score - score_24h.risk_score)::numeric, 1) as risk_change_24h,
    score_7d.risk_score                                        as risk_score_7d_ago,
    round((latest.risk_score - score_7d.risk_score)::numeric, 1)  as risk_change_7d,
    case
        when score_24h.risk_level is null then 'NEW'
        when {{ risk_level_rank('latest.risk_level') }} > {{ risk_level_rank('score_24h.risk_level') }} then 'UP'
        when {{ risk_level_rank('latest.risk_level') }} < {{ risk_level_rank('score_24h.risk_level') }} then 'DOWN'
        else 'SAME'
    end                                                        as level_trend_24h,
    latest.computed_at                                         as scored_at
from latest
left join {{ ref('dim_coin') }} as dim_coin using (base_asset)
left join score_24h using (base_asset)
left join score_7d using (base_asset)
