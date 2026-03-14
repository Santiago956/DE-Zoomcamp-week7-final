# Data Engineering Zoomcamp - Week 7 Streaming Workshop

This repository contains a local streaming workshop built with:

- Python producer and consumer
- Redpanda as the Kafka-compatible broker
- PyFlink for stream processing
- PostgreSQL for sink tables

Pipeline:

`Producer -> Redpanda/Kafka -> Flink -> PostgreSQL`

## Dataset

The workshop uses NYC green taxi trips for October 2025:

- source file: `green_tripdata_2025-10.parquet`
- total rows: `49,416`

## Services

Main services are defined in [docker-compose.yml](docker-compose.yml):

- `redpanda`
- `jobmanager`
- `taskmanager`
- `postgres`

Notes:

- Kafka external access: `localhost:9092`
- Kafka internal Docker access: `redpanda:29092`
- Flink UI: `http://localhost:8081`
- PostgreSQL host port: `5433`
- PostgreSQL internal Docker host: `postgres:5432`

## Project files

### Producer / consumer

- [src/producers/green_trip_producer.py](src/producers/green_trip_producer.py)
- [src/consumers/green_trip_consumer.py](src/consumers/green_trip_consumer.py)

### Flink jobs

- [src/job/green_trips_pass_through_job.py](src/job/green_trips_pass_through_job.py)
- [src/job/green_trips_aggregation_job.py](src/job/green_trips_aggregation_job.py)
- [src/job/green_trips_5min_window_job.py](src/job/green_trips_5min_window_job.py)
- [src/job/green_trips_session_window_job.py](src/job/green_trips_session_window_job.py)
- [src/job/green_trips_hourly_tips_job.py](src/job/green_trips_hourly_tips_job.py)

## Setup

### 1. Python environment

Use the project virtual environment:

```bash
source .venv/bin/activate
```

### 2. Start services

```bash
docker compose up -d
```

### 3. Recreate Kafka topic if needed

```bash
docker exec de-zoomcamp-week7-redpanda-1 rpk topic delete green-trips
docker exec de-zoomcamp-week7-redpanda-1 rpk topic create green-trips
```

### 4. Produce events

```bash
python src/producers/green_trip_producer.py
```

### 5. Run Flink jobs

Example:

```bash
docker exec de-zoomcamp-week7-jobmanager-1 \
  flink run -py /opt/src/job/green_trips_hourly_tips_job.py --pyFiles /opt/src -d
```

## PostgreSQL sink tables

The workshop writes results to these tables:

- `processed_green_trips`
- `processed_green_trips_aggregated`
- `green_trips_5min_window`
- `green_trips_session_window`
- `green_trips_hourly_tips`

## Questions and answers

### Q1. Roughly how long did the producer take to send the dataset?

Answer: about `2.22 seconds` for the clean October 2025 run.

### Q2. How many trips had `trip_distance > 5.0`?

Answer: `8,506`

### Q3. In a 5-minute tumbling window, which `PULocationID` had the most trips in a single window?

Answer: `74`

Top result:

- window start: `2025-10-22 08:40:00`
- trips: `15`

### Q4. In a 5-minute session window grouped by `PULocationID`, how many trips were in the longest session?

Answer: `81`

Top result:

- `PULocationID = 74`
- session start: `2025-10-08 06:46:14`
- session end: `2025-10-08 08:27:40`

### Q5. In a 1-hour tumbling window across all locations, which hour had the highest total `tip_amount`?

Answer: `2025-10-16 18:00:00`

Top result from `green_trips_hourly_tips`:

- window start: `2025-10-16 18:00:00`
- total tip amount: `510.86`

## Flink job notes

- Event time is based on `lpep_pickup_datetime`
- Watermark tolerance is `5 seconds`
- Parallelism is set to `1` because the Kafka topic has `1` partition
- JSON parse errors are ignored in Flink to avoid bad records breaking the job
- Producer sanitizes `NaN` values before sending to Kafka

## Useful queries

Top 5-minute windows:

```sql
SELECT window_start, PULocationID, num_trips
FROM green_trips_5min_window
ORDER BY num_trips DESC, PULocationID ASC
LIMIT 10;
```

Top session windows:

```sql
SELECT window_start, window_end, PULocationID, num_trips
FROM green_trips_session_window
ORDER BY num_trips DESC, PULocationID ASC
LIMIT 10;
```

Top hourly tip totals:

```sql
SELECT window_start, total_tip_amount
FROM green_trips_hourly_tips
ORDER BY total_tip_amount DESC
LIMIT 10;
```
