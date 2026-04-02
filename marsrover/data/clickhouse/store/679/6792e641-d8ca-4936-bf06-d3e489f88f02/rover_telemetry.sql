ATTACH TABLE _ UUID 'c6edf13d-60eb-4767-9d40-9d237d3f9dff'
(
    `event_id` String,
    `rover_id` String,
    `timestamp` String,
    `temperature` Float64,
    `speed` Float64,
    `battery_level` Float64,
    `tilt_x` Float64,
    `tilt_y` Float64
)
ENGINE = MergeTree
ORDER BY timestamp
SETTINGS index_granularity = 8192
