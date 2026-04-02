DROP VIEW IF EXISTS telemetry_mv;
DROP TABLE IF EXISTS kafka_telemetry;
DROP TABLE IF EXISTS rover_telemetry;

CREATE TABLE IF NOT EXISTS rover_telemetry (
    event_id String,
    rover_id String,
    timestamp String,
    temperature Float64,
    speed Float64,
    battery_level Float64,
    tilt_x Float64,
    tilt_y Float64
) ENGINE = MergeTree() ORDER BY timestamp;

CREATE TABLE IF NOT EXISTS kafka_telemetry (
    event_id String,
    rover_id String,
    timestamp String,
    temperature Float64,
    speed Float64,
    battery_level Float64,
    tilt_x Float64,
    tilt_y Float64
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'rover.telemetry.raw',
         kafka_group_name = 'clickhouse_group_v2',
         kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW IF NOT EXISTS telemetry_mv TO rover_telemetry AS
SELECT event_id, rover_id, timestamp, temperature, speed, battery_level, tilt_x, tilt_y FROM kafka_telemetry;
