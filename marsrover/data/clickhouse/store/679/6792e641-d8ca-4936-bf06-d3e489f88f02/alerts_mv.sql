ATTACH MATERIALIZED VIEW _ UUID '7c518475-0d47-4e4a-9edb-67162582a836' TO default.rover_alerts
(
    `alert_id` String,
    `rover_id` String,
    `alert_type` String,
    `recorded_temp` Float64,
    `timestamp` String
) AS
SELECT
    alert_id,
    rover_id,
    alert_type,
    recorded_temp,
    timestamp
FROM default.kafka_alerts
