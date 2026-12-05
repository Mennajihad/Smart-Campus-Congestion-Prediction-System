import csv
import json
import time
import os
from pathlib import Path
from kafka import KafkaProducer

# Kafka configuration
bootstrap_server = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"
)

topic = os.getenv("KAFKA_TOPIC", "campus_events")

producer = KafkaProducer(
    bootstrap_servers=bootstrap_server,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

# Dataset path
file_path = (
    Path(__file__).resolve().parent
    / "data"
    / "campus_events.csv"
)

count = 0

print("Starting Kafka Producer...")

try:
    with open(file_path, newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        for event in reader:
            producer.send(
                topic,
                key=event["location_id"].encode("utf-8"),
                value=event
            ).get(timeout=10)

            count += 1
            print(f"Event {count} sent: {event}")

            time.sleep(0.1)

    producer.flush()
    print("All events sent successfully!")
    print("Total events sent:", count)

finally:
    producer.close()