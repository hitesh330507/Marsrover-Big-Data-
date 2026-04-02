import json
import time
import random
import uuid
from datetime import datetime
from confluent_kafka import Producer

KAFKA_BROKER = 'localhost:29092'
TOPIC = 'rover.telemetry.raw'
ROVERS = ['curiosity', 'perseverance', 'opportunity', 'spirit']

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        pass # To avoid spam. Can be enabled for debug.
        # print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def generate_telemetry(rover_id):
    """Generates mock telemetry data for a Mars Rover"""
    return {
        "event_id": str(uuid.uuid4()),
        "rover_id": rover_id,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "temperature": round(random.uniform(-100.0, 20.0), 2),
        "speed": round(random.uniform(0.0, 5.0), 2),
        "battery_level": round(random.uniform(20.0, 100.0), 2),
        "tilt_x": round(random.uniform(-15.0, 15.0), 2), # Degrees
        "tilt_y": round(random.uniform(-15.0, 15.0), 2),
    }

def main():
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'client.id': 'rover-python-producer',
        'enable.idempotence': True, # EXACTLY ONCE semantics (retries safely)
        'acks': 'all'
    }
    
    producer = Producer(conf)
    print(f"Starting to produce telemetry to '{TOPIC}' on {KAFKA_BROKER}...")
    
    try:
        while True:
            for rover in ROVERS:
                telemetry = generate_telemetry(rover)
                # Keying by rover_id ensures events for the same rover hit the same partition
                producer.produce(
                    TOPIC,
                    key=rover,
                    value=json.dumps(telemetry).encode('utf-8'),
                    callback=delivery_report
                )
            
            # Serve delivery callback queue
            producer.poll(0)
            
            # Throttle output
            time.sleep(1) 
            
    except KeyboardInterrupt:
        print("\nStopping producer gracefully...")
    finally:
        # Wait for any outstanding messages to be delivered and delivery report callbacks to be triggered.
        producer.flush()

if __name__ == "__main__":
    main()
