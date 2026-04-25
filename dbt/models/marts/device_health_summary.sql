with hourly_rollup as (
    select
        toStartOfHour(window_start) as metric_hour,
        device_id,
        event_type,
        location,
        health_status,
        sum(events)                    as total_events,
        round(avg(avg_reading), 2)     as avg_reading,
        round(min(min_reading), 2)     as min_reading,
        round(max(max_reading), 2)     as max_reading
    from {{ ref('stg_device_metrics') }}
    group by 1, 2, 3, 4, 5
)

select
    metric_hour,
    device_id,
    event_type,
    location,
    health_status,
    total_events,
    avg_reading,
    min_reading,
    max_reading
from hourly_rollup
