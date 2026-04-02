import os
import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource, 
    KafkaSink, 
    KafkaRecordSerializationSchema, 
    KafkaOffsetsInitializer
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.typeinfo import Types

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:29092')
INPUT_TOPIC = 'rover.telemetry.raw'
OUTPUT_TOPIC = 'rover.alerts'

def run_flink_job():
    from pyflink.common import Configuration
    config = Configuration()
    config.set_string("jobmanager.rpc.address", "localhost")
    config.set_integer("jobmanager.rpc.port", 8081)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    # Automatically load required Flink Kafka connector at runtime from container path.
    env.add_jars("file:///opt/flink/lib/flink-sql-connector-kafka-3.0.0-1.17.jar")
    
    # 1. Setup Kafka Source
    source = KafkaSource.builder() \
        .set_bootstrap_servers(KAFKA_BROKER) \
        .set_topics(INPUT_TOPIC) \
        .set_group_id("rover-anomaly-group") \
        .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "Telemetry Source")

    # 2. Parse JSON string to Python dictionary
    def parse_json(value):
        try:
            return json.loads(value)
        except Exception as e:
            print(f"Failed to parse JSON: {e}")
            return None

    # 3. Anomaly Detection Logic (e.g., motor temperature threshold)
    def detect_anomaly(data):
        if data:
            temp = data.get('temperature', 0)
            if temp > 15.0: # Alert threshold
                alert = {
                    "alert_id": data.get("event_id"),
                    "rover_id": data.get("rover_id"),
                    "timestamp": data.get("timestamp"),
                    "alert_type": "HIGH_TEMPERATURE",
                    "recorded_temp": temp,
                    "threshold": 15.0
                }
                return json.dumps(alert)
        return None

    parsed_stream = stream.map(parse_json, output_type=Types.PICKLED_BYTE_ARRAY())
    alerts_stream = parsed_stream \
        .map(detect_anomaly, output_type=Types.STRING()) \
        .filter(lambda x: x is not None)

    # 4. Setup Kafka Sink for Alerts
    sink = KafkaSink.builder() \
        .set_bootstrap_servers(KAFKA_BROKER) \
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder() \
                .set_topic(OUTPUT_TOPIC) \
                .set_value_serialization_schema(SimpleStringSchema()) \
                .build()
        ) \
        .build()

    alerts_stream.sink_to(sink)
    alerts_stream.print() # Print alerts to stdout for local debugging

    print(f"Starting Flink ML Anomaly Detection Job on {KAFKA_BROKER}...")
    env.execute("Rover Real-time Anomaly Detection")

if __name__ == '__main__':
    run_flink_job()
