-- Hourly time spine for the MetricFlow semantic layer (from 2025-01-01 to a year ahead)
{{ config(materialized='table') }}
select hour_start as date_hour
from generate_series(
    '2025-01-01'::timestamptz,
    date_trunc('hour', current_timestamp) + interval '365 days',
    interval '1 hour'
) as hour_start
