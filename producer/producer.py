
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer


# Configuration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-events")
NUM_SENSORS = int(os.getenv("NUM_SENSORS", "100"))
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "100"))
MAX_EVENTS = int(os.getenv("MAX_EVENTS", "1000"))
RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))

rng = random.Random(RANDOM_SEED)


def generate_event(run_id, event_number):
    """Generate a synthetic IoT sensor measurement."""
    sensor_id = rng.randint(1, NUM_SENSORS)

    return {
        "event_id": f"{run_id}-{event_number:08d}",
        "sensor_id": f"sensor-{sensor_id:03d}",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "temperature": round(rng.uniform(15.0, 35.0), 2),
        "humidity": round(rng.uniform(30.0, 80.0), 2),
    }


def main():
    if NUM_SENSORS <= 0 or EVENTS_PER_SECOND <= 0 or MAX_EVENTS < 0:
        raise ValueError("Invalid producer configuration")

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "iot-sensor-producer",
        "acks": "all",
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
        "compression.type": "lz4",
        "message.timeout.ms": 30000,
    })

    delivered = 0
    failed = 0
    sent = 0
    run_id = uuid.uuid4().hex

    def delivery_report(error, message):
        nonlocal delivered, failed

        if error is not None:
            failed += 1
            if failed <= 10:
                print(f"Delivery failed: {error}")
        else:
            delivered += 1

    print(f"Starting sensor producer: {run_id}")
    print(f"Sensors: {NUM_SENSORS}")
    print(f"Target rate: {EVENTS_PER_SECOND} events/s")
    print(f"Maximum events: {MAX_EVENTS or 'unlimited'}")

    start_time = time.monotonic()

    try:
        while MAX_EVENTS == 0 or sent < MAX_EVENTS:
            event = generate_event(run_id, sent + 1)

            while True:
                try:
                    producer.produce(
                        topic=TOPIC,
                        key=event["sensor_id"],
                        value=json.dumps(event),
                        callback=delivery_report,
                    )
                    break
                except BufferError:
                    producer.poll(0.1)

            sent += 1
            producer.poll(0)

            if sent % 1000 == 0:
                print(f"Queued: {sent} | Delivered: {delivered}")

            next_event = start_time + sent / EVENTS_PER_SECOND
            time.sleep(max(0, next_event - time.monotonic()))

    except KeyboardInterrupt:
        print("Producer stopped by user.")

    finally:
        remaining = producer.flush(30)
        duration = time.monotonic() - start_time

        print("\n--- Producer Summary ---")
        print(f"Queued events: {sent}")
        print(f"Delivered events: {delivered}")
        print(f"Failed events: {failed}")
        print(f"Pending events: {remaining}")
        print(f"Duration: {duration:.2f} seconds")
        print(f"Throughput: {delivered / duration:.2f} events/s")

    if failed or remaining or delivered != sent:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
