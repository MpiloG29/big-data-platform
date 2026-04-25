select
    window_start,
    device_id,
    event_type,
    location,
    events,
    avg_reading,
    min_reading,
    max_reading,
    case
        when event_type = 'temperature'
             and location = 'warehouse-a'
             and avg_reading > 5  then 'critical'
        when event_type = 'temperature'
             and location = 'warehouse-a'
             and avg_reading > 3  then 'warning'
        when event_type = 'temperature'
             and location = 'server-room'
             and avg_reading > 28 then 'critical'
        when event_type = 'temperature'
             and location = 'server-room'
             and avg_reading > 25 then 'warning'
        when event_type = 'temperature'
             and avg_reading > 30 then 'critical'
        when event_type = 'temperature'
             and avg_reading > 25 then 'warning'
        when event_type = 'humidity'
             and (avg_reading > 80 or avg_reading < 20) then 'critical'
        when event_type = 'humidity'
             and (avg_reading > 70 or avg_reading < 30) then 'warning'
        else 'healthy'
    end as health_status
from {{ source('analytics', 'device_metrics') }}
