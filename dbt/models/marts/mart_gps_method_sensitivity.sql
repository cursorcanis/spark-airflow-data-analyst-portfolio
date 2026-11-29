-- How robust is "the feed's times run ahead of the bus"? Three ways to time each arrival, on the same arrivals:
--   feed            : the arrival time GTFS-realtime reports
--   gps_closest_fix : the GPS fix nearest the stop (leans late when a bus dwells: it can pick a mid-dwell fix)
--   gps_zone_entry  : the moment the bus entered 50 m of the stop, interpolated between two fixes <= 90 s apart
-- and three on-time boundary positions: as defined, and both boundaries moved 15 s either way. GPS fixes are
-- ~30 s apart, so +/-15 s is the timing uncertainty of a GPS estimate; a finding that survives the shift is
-- not an artifact of where an arrival happens to sit relative to the boundary.
-- Only arrivals where both GPS estimates exist are used, so every row describes the same arrivals.
with base as (
    select
        f.delay_s,
        g.gps_offset_s,
        g.gps_arrive_offset_s
    from {{ ref('fct_stop_arrival') }} as f
    join {{ ref('stg_rt__arrival_gps_check') }} as g using (service_date, trip_id, stop_sequence)
    where g.gps_confirmed and g.gps_arrive_offset_s is not null and f.delay_s is not null
),
per_method as (
    select 'feed' as method, delay_s, null::int as offset_s from base
    union all
    select 'gps_closest_fix', delay_s - gps_offset_s, gps_offset_s from base
    union all
    select 'gps_zone_entry', delay_s - gps_arrive_offset_s, gps_arrive_offset_s from base
),
shifts as (
    select unnest(array[-15, 0, 15]) as boundary_shift_s
),
classified as (
    select
        m.method,
        s.boundary_shift_s,
        m.offset_s,
        m.delay_s < {{ var('on_time_early_s') }} + s.boundary_shift_s as is_early,
        m.delay_s > {{ var('on_time_late_s') }} + s.boundary_shift_s as is_late,
        abs(m.delay_s - {{ var('on_time_early_s') }}) <= 15
            or abs(m.delay_s - {{ var('on_time_late_s') }}) <= 15 as is_near_boundary
    from per_method as m
    cross join shifts as s
)
select
    method,
    boundary_shift_s,
    count(*) as arrivals,
    round(100.0 * avg(is_early::int), 1) as pct_early,
    round(100.0 * avg((not is_early and not is_late)::int), 1) as pct_on_time,
    round(100.0 * avg(is_late::int), 1) as pct_late,
    round(100.0 * avg(is_near_boundary::int), 1) as pct_within_15s_of_boundary,
    round((percentile_cont(0.5) within group (order by offset_s))::numeric) as median_offset_s
from classified
group by 1, 2
