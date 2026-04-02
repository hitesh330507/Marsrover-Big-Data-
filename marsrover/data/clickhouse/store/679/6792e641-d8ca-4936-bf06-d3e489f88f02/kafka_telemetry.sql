ATTACH TABLE _ UUID '72e86382-4634-44f5-aff9-3528204f7592'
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
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'rover.telemetry.raw', kafka_group_name = 'clickhouse_group_v2', kafka_format = 'JSONEachRow'
