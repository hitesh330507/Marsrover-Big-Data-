ATTACH TABLE _ UUID '9e9f6baa-37be-44a5-8421-eb82b30ce682'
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
