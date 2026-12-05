import csv
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

data_dir = Path(__file__).resolve().parent / "data"

with open(data_dir / "campus_locations.csv", newline="") as file:
    locations = list(csv.DictReader(file))

events = []
start_time = datetime(2026, 11, 1, 8, 0)

# Generate student entry and exit events
for i in range(5000):
    location = random.choice(locations)
    student_id = f"S{i + 1:05d}"

    day = random.randint(0, 29)

    # Higher activity during peak hours
    hour = random.choices(
        [8, 9, 10, 11, 12, 13, 14, 15],
        weights=[10, 15, 20, 30, 35, 25, 15, 5]
    )[0]

    entry_time = start_time + timedelta(
        days=day,
        hours=hour - 8,
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59)
    )

    exit_time = entry_time + timedelta(
        minutes=random.randint(10, 90)
    )

    for event_type, timestamp in [
        ("ENTRY", entry_time),
        ("EXIT", exit_time)
    ]:
        event = {
            "event_id": str(uuid.uuid4()),
            "student_id": student_id,
            "location_id": location["location_id"],
            "timestamp": timestamp.isoformat(),
            "event_type": event_type
        }

        events.append(event)

# Add duplicate events for Bloom Filter testing
duplicates = random.sample(events, 500)
events.extend(event.copy() for event in duplicates)

# Sort events by timestamp
events.sort(key=lambda event: event["timestamp"])

# Save events to CSV
output_file = data_dir / "campus_events.csv"

with open(output_file, "w", newline="") as file:
    writer = csv.DictWriter(
        file,
        fieldnames=[
            "event_id",
            "student_id",
            "location_id",
            "timestamp",
            "event_type"
        ]
    )

    writer.writeheader()
    writer.writerows(events)

print("Dataset generated successfully!")
print("Unique events: 10000")
print("Duplicate events: 500")
print("Total events:", len(events))
print("Saved to:", output_file)