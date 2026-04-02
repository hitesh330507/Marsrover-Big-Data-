ATTACH MATERIALIZED VIEW _ UUID '6a874f15-b5fd-4058-aa1d-f4e5051d837e' TO default.rover_telemetry
(
    `event_id` String,
    `rover_id` String,
    `timestamp` String,
    `temperature` Float64,
    `speed` Float64,
    `battery_level` Float64,
    `tilt_x` Float64,
    `tilt_y` Float64
) AS
SELECT
    event_id,
    rover_id,
    timestamp,
    temperature,
    speed,
    battery_level,
    tilt_x,
    tilt_y
FROM default.kafka_telemetry
