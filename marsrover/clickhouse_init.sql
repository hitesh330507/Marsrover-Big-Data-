CREATE TABLE IF NOT EXISTS rover_telemetry (
    event_id String,
    rover_id String,
    timestamp String,
    temperature Float64,
    speed Float64,
    battery_level Float64
) ENGINE = MergeTree() ORDER BY timestamp;

CREATE TABLE IF NOT EXISTS kafka_telemetry (
    event_id String,
    rover_id String,
    timestamp String,
    temperature Float64,
    speed Float64,
    battery_level Float64
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'rover.telemetry.raw',
         kafka_group_name = 'clickhouse_group',
         kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW IF NOT EXISTS telemetry_mv TO rover_telemetry AS
SELECT event_id, rover_id, timestamp, temperature, speed, battery_level FROM kafka_telemetry;

CREATE TABLE IF NOT EXISTS rover_alerts (
    alert_id String,
    rover_id String,
    alert_type String,
    recorded_temp Float64,
    timestamp String
) ENGINE = MergeTree() ORDER BY timestamp;

CREATE TABLE IF NOT EXISTS kafka_alerts (
    alert_id String,
    rover_id String,
    alert_type String,
    recorded_temp Float64,
    timestamp String
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'rover.alerts',
         kafka_group_name = 'clickhouse_alerts_group',
         kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW IF NOT EXISTS alerts_mv TO rover_alerts AS
SELECT alert_id, rover_id, alert_type, recorded_temp, timestamp FROM kafka_alerts;
