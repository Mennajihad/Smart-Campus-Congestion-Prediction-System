# Amir Alaa Mohammad Abdo · Scala integration

Use this guide for the dashboard on Amir-Integration. The shared root guide still describes the previous Python dashboard. All dashboard logic, CSV replay, persistence and tests here run in Scala 2.13 on Java 21. The only application dependency is the official MongoDB Scala driver. Spark runs in the team's separate JVM and communicates through BSON.

## Local Windows demo

Use a running MongoDB Community Server, JDK 21 and sbt. From the repository root in PowerShell run

```powershell
Set-Location amir
$env:MONGODB_URI = "mongodb://127.0.0.1:27017"
$env:MONGODB_DATABASE = "smart_campus"
$env:MONGODB_COLLECTION = "streaming_metrics"
$env:CAMPUS_DATA = "../data"
sbt test
sbt "Test / runMain amir.Checks --mongo" "runMain amir.Demo"
sbt "runMain amir.Dashboard"
```

Open [the dashboard](http://localhost:8501/). It prefers Spark windows and shows the labeled Kafka replay when the stream is empty and a replay exists. Use the source menu to pin a mode. Stop the foreground dashboard with Ctrl+C.

| Mode | Default MongoDB database | Origin |
| --- | --- | --- |
| [Spark stream](http://localhost:8501/?source=stream) | smart_campus | Team Spark job |
| [Kafka replay](http://localhost:8501/?source=replay) | smart_campus_replay | Synthetic CSV through the actual producer, Kafka and Spark job |
| [CSV demo](http://localhost:8501/?source=demo) | smart_campus_demo | Local Scala adapter and illustrative forecasts |

For local streaming set MONGODB_URI to mongodb://127.0.0.1:27017 in the Spark terminal. For a separate replay set MONGODB_DATABASE to smart_campus_replay **only in the Spark terminal** and use a separate CHECKPOINT_LOCATION. Keep the dashboard base database smart_campus. Start the broker and create campus_events before starting Spark. Wait for initial offsets before running the existing producer. Use fresh offsets and an empty replay database for an independent run.

The bounded integration check used the first 1,352 rows in CSV order. With that replay stopped at committed offset 1352, run `sbt "Test / runMain amir.Checks --replay=1352"` from amir. Adjust the count for another completed prefix. This check reads the actual Spark windows and compares them against the ordered CSV, including duplicate removal, capacity, timestamps, counts, net flow and occupancy. It does not populate streaming_metrics.

Each active alert represents one facility with HIGH occupancy or a HIGH forecast. No forecast is displayed when a matching prediction is missing. The last update is the latest processed_at across the source. Each card displays its own event window end. Select History to expand a facility's timeline.

## Docker demonstration

Run from the repository root in PowerShell with Docker Desktop and Compose v2. Keep both Compose files in the command. The overlay replaces the shared Python health check with amir.Health and retains existing services, ports and the MongoDB volume.

```powershell
docker compose -f docker-compose.yml -f amir/compose.yml config --quiet
docker compose -f docker-compose.yml -f amir/compose.yml up -d --build --wait mongodb dashboard
docker compose -f docker-compose.yml -f amir/compose.yml exec dashboard java -cp 'lib/*' amir.Demo
docker compose -f docker-compose.yml -f amir/compose.yml ps
```

Open [CSV demo](http://localhost:8501/?demo=1). Select a facility and click Apply. Expand a history row for its occupancy chart. Check Pause and click Refresh to stop automatic refresh. The demo uses the bundled unquoted CSV format, deduplicates by event_id, groups by facility and five-minute period, and stops at 12:30 on the last day. Its five-minute forecast repeats the latest net flow, floored at zero. It is illustrative only. Replaying identical data updates existing windows. Choose a fresh database name for a different dataset.

## Spark integration

```powershell
docker compose -f docker-compose.yml -f amir/compose.yml up -d --build --wait
```

Follow the team's [Spark instructions](../SparkStreaming/README_AR.md) to run the query before the producer. Match the JVM timezone to CAMPUS_TIMEZONE. Check [Spark stream](http://localhost:8501/) after a batch reaches MongoDB. The bundled producer sends synthetic events. No Kafka consumer or Spark code is duplicated in this module.

Scala reads streaming_metrics without altering its documents. It adds indexes and writes derived collections when a page loads. A refresh sorts all windows by window_start and accumulates net_flow independently for each location_id. Full replay handles corrections at the scale of this dataset. A larger deployment should move replay out of HTTP requests. The latest recorded time can differ by facility. Missing events and a nonempty start bias occupancy. Negative balances are unknown.

Spark congestion_indicator measures entry_count divided by capacity. The dashboard's occupancy_level measures estimated people divided by capacity. Both use 40% and 75% thresholds. Overall uses summed people and capacity. Peak hours average recorded windows only.

| Collection | Contract |
| --- | --- |
| streaming_metrics | Team BSON documents with location_id, location_name, capacity, batch_id, window_start, window_end, processed_at, entry_count, exit_count, total_events, net_flow, entry_pressure_ratio and congestion_indicator |
| occupancy | Original fields plus occupancy and occupancy_level |
| predictions | Source key, source_processed_at, predicted_occupancy, predicted_level, model, target and results |
| bloom_results | Run ID as _id, processed_at and results |

The first three collections have unique (location_id, window_start) keys and time indexes. Bloom results have a processed_at index. Use Storage.initialize() before access. Pass a row from Storage.load(), predicted count, future epoch milliseconds, model name and optional BSON results to savePrediction. Call saveBloom with a stable run ID and BSON results. Forecasts with outdated source timestamps are hidden. The team's model and Bloom module are absent on this branch. No live predictions are generated here.

## Configuration and testing

Amir's local Scala programs read MONGODB_URI (default mongodb://127.0.0.1:27017). MONGODB_DATABASE defaults to smart_campus with _demo appended for CSV replay. MONGODB_COLLECTION defaults to streaming_metrics. REFRESH_SECONDS defaults to 15 and CAMPUS_TIMEZONE to Asia/Jerusalem. Keep this unauthenticated stack local. Never commit credentials.

For offline checks use JDK 21 and sbt from the root. For local execution start MongoDB first.

```powershell
Set-Location amir
sbt test
$env:CAMPUS_DATA = "../data"
sbt "runMain amir.Demo"
sbt "runMain amir.Dashboard"
```

For live checks use a separate shell at the repository root with the Compose services running.

```powershell
docker compose -f docker-compose.yml -f amir/compose.yml exec dashboard java -cp 'lib/*' amir.Checks --mongo
Invoke-RestMethod http://localhost:8501/health
docker compose -f docker-compose.yml -f amir/compose.yml down
```

The live checks create and drop only a randomly named test database. The health endpoint checks HTTP availability. The dashboard returns 503 with a recovery message on database errors. The manual integration workflow also imports the demo and checks the rendered page. It does not run the team's producer or Spark job.
