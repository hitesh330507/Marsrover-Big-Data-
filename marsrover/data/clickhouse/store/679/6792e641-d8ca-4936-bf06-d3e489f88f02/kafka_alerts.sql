ATTACH TABLE _ UUID '5e1fcf27-35a6-4f51-9053-e766b913520a'
(
    `alert_id` String,
    `rover_id` String,
    `alert_type` String,
    `recorded_temp` Float64,
    `timestamp` String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'rover.alerts', kafka_group_name = 'clickhouse_alerts_group', kafka_format = 'JSONEachRow'
