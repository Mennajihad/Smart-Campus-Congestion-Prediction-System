# Smart Campus Congestion Monitoring System

## Project Overview

Smart Campus is a Big Data project designed to monitor
and analyze student movement across university locations.
The system processes entry and exit events, identifies
duplicate records, analyzes congestion, and predicts
future congestion levels.

## Technologies Used

- Python 3.12
- Apache Kafka
- Apache Spark 3.5.5
- Spark Structured Streaming
- Spark SQL
- MongoDB
- Docker Compose
- Bloom Filter
- Streamlit
- Pandas and Plotly

## Project Components

- data_generator.py: Generates campus event data.
- kafka_producer.py: Sends events to Kafka.
- spark_streaming.py: Processes streaming events.
- spark_analysis.py: Analyzes campus activity and peak hours.
- congestion_analysis.py: Calculates occupancy and congestion.
- bloom_filter.py: Detects possible duplicate events and
  compares performance with an Exact Set.
- congestion_prediction.py: Predicts future congestion.
- dashboard.py: Displays results through a visual dashboard.
- docker-compose.yml: Configures Kafka and MongoDB.
- requirements.txt: Contains Python dependencies.

## System Architecture

Data Generator -> Kafka -> Spark Streaming -> MongoDB -> Dashboard

Historical data is also used for batch analysis,
duplicate detection, and congestion prediction.

## Dataset

The project uses two CSV files:

- data/campus_events.csv
- data/campus_locations.csv

The event dataset contains 10,500 records,
including 10,000 unique events and 500 duplicates.

## Bloom Filter Results

- Total events: 10,500
- Unique events: 10,000
- Duplicate events: 500
- False positives: 7
- Observed false positive rate: 0.07%
- Bloom Filter peak memory: 13.14 KB
- Exact Set peak memory: 640.26 KB
- Bloom Filter execution time: 0.3664 seconds
- Exact Set execution time: 0.0008 seconds

The Bloom Filter uses significantly less memory,
while the Exact Set is faster in this experiment.

## Streaming Processing

Spark Structured Streaming reads events from Kafka,
validates records, and performs aggregation using:

- 5-minute time windows
- 10-minute watermark
- Entry and exit counts
- Location-based aggregation

The processed results are stored in MongoDB.

## How to Run the Project

### 1. Prerequisites

- Python 3.12
- Java compatible with Spark 3.5.5
- Docker Desktop

### 2. Install dependencies

    py -3.12 -m pip install -r requirements.txt

### 3. Start Kafka and MongoDB

    docker compose up -d

### 4. Generate data if needed

    py -3.12 data_generator.py

### 5. Start Spark Streaming

    py -3.12 spark_streaming.py

### 6. Run Kafka Producer in a separate terminal

    py -3.12 kafka_producer.py

### 7. Run batch analysis

    py -3.12 spark_analysis.py
    py -3.12 congestion_analysis.py
    py -3.12 bloom_filter.py

### 8. Run congestion prediction

    py -3.12 congestion_prediction.py

### 9. Launch the dashboard

    py -3.12 -m streamlit run dashboard.py

Dashboard: http://localhost:8501

Spark UI: http://localhost:4040

## Team Members

- Bana Ayman Aziz Kayed - Data Engineering
- Nouraldeen Abdulkarim Hamed Eshteyeh - Spark Streaming
- Menatallah Jehad Khalil Kharmeh - Bloom Filter and Prediction
- Amir Alaa Mohammad Abdo - Team Leader and Integration

## Conclusion

The project demonstrates how Big Data technologies
can be combined to monitor campus activity, analyze
congestion, detect duplicate events, and support
campus management decisions.