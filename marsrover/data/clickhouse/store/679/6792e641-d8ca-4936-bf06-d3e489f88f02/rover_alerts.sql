ATTACH TABLE _ UUID '61a5c602-015d-4339-a2f6-65328e73afba'
(
    `alert_id` String,
    `rover_id` String,
    `alert_type` String,
    `recorded_temp` Float64,
    `timestamp` String
)
ENGINE = MergeTree
ORDER BY timestamp
SETTINGS index_granularity = 8192
