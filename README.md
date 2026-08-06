# StreamFlow — IoT Smart Home Data Platform

📊 [View the full presentation & demo](https://docs.google.com/presentation/d/1uqBY-iPWMTqgCYBvwdFDknTXwT8tmkANTjjbmeIiOCg/edit?usp=sharing)

## What is this, and why did we build it?

Picture a smart home wired with sensors — temperature, humidity, motion, smoke, and battery monitors scattered across every room. Each one of those devices is constantly generating small pieces of data: a temperature reading here, a motion trigger there, a battery level check every few minutes. Individually, none of that data means much. But together, it tells a story — and if nobody is listening to that story in real time, the moment that actually matters can slip right past unnoticed.

That's the problem StreamFlow was built to solve. In our original pitch, we framed it around a simple, uncomfortable scenario: a smoke detector's battery quietly dies in the middle of the night, and because there's no system watching for that kind of event, nobody finds out until it's too late. A smart home full of sensors is only as useful as the pipeline behind it that actually catches, stores, and surfaces what those sensors are saying. Without that pipeline, "smart" devices are really just data collecting dust.

*(Note: adjust this section to match the exact framing/story from our pitch deck if the wording differs — this is the general shape of it from memory.)*

StreamFlow is our answer to that problem: an end-to-end data platform that takes raw sensor events, in real time, and turns them into something a person — technical or not — can actually look at and act on. That's true whether you're a data engineer reading the raw event stream, or someone glancing at a dashboard trying to answer a simple question like "is anything wrong in my house right now?"

## What we actually built

The project has two phases, each with a distinct job:

**Phase 1 — the real-time pipeline.** A Python script simulates four smart-home devices (living room, bedroom, kitchen, hallway) continuously emitting the five event types described above. Those events stream through Kafka (via Redpanda) into a Spark Structured Streaming job, which validates them, splits out anything malformed into a separate "rejected" folder for auditing, and writes the clean data into a Parquet-based storage lakehouse. Apache Airflow then orchestrates a batch job on top of that data, producing summary tables (volume by device, min/max/avg by event type, activity by room).

**Phase 2 — the enterprise analytics layer.** The validated data feeds into Snowflake, structured using the medallion architecture: a Bronze layer holding the raw ingested records, a Silver layer with typed, deduplicated, validated events (plus a dedicated table for anything that fails validation), and a Gold layer built as a proper star schema (a central fact table of events, joined to dimension tables for devices, event types, and dates). On top of that sit nine defined KPIs — things like total events, distinct devices, smoke-event rate, and average battery level — both as SQL queries against Snowflake and as DAX measures in a live Power BI dashboard. The whole Bronze → Silver → Gold pipeline is automated through Airflow, not run by hand.

### Deliverables checklist

- Real-time IoT event simulator (`jobs/producers/mock_iot_producer.py`)
- Kafka/Redpanda streaming broker
- Spark Structured Streaming consumer with schema validation and dead-letter handling
- Parquet-based lakehouse storage (raw, rejected, and summary zones)
- Airflow DAG orchestrating the Phase 1 batch summary job (`iot_summary_analytics`)
- Snowflake Bronze/Silver/Gold medallion architecture (`Phase2/sql/bronze.sql`, `silver.sql`, `gold.sql`)
- Nine defined business KPIs, as both SQL queries and Power BI DAX measures
- Airflow DAG orchestrating the full Snowflake pipeline end to end (`streamflow_snowflake_pipeline`), including an automated data-quality reconciliation check (Bronze count = Silver + Rejected count)
- Interactive Power BI dashboard, live-connected to Snowflake, with KPI, trend, and domain-specific analysis pages *(file pending — being added by teammate)*

## Architecture, for the technical reader

```
Phase 1 (Streaming Ingestion)
  mock_iot_producer.py → Redpanda (Kafka API) → Spark Structured Streaming
       → storage/raw/events (valid) + storage/dlq/events (rejected)
       → Airflow (iot_summary_analytics DAG) → storage/summary/* (batch aggregates)

Phase 2 (Enterprise Analytics)
  storage/raw/events (Parquet) → Snowflake stage → COPY INTO
       → BRONZE_EVENTS_RAW → SILVER_EVENTS / SILVER_REJECTED_EVENTS
       → DIM_ENTITY, DIM_EVENT_TYPE, DIM_DATE, FACT_EVENTS (star schema)
       → KPI SQL queries → Power BI (DAX measures, live connection)
  Orchestrated end to end by Airflow (streamflow_snowflake_pipeline DAG):
       check_source_files → load_bronze → run_silver → run_quality_checks → build_gold → publish_summary
```

**Tech stack:** Python, Apache Kafka (Redpanda), Apache Spark Structured Streaming, Apache Airflow (LocalExecutor, DockerOperator + PythonOperator), Parquet, Docker Compose, Snowflake, Power BI.

## Path Directory

```
Phase1_Project2/
├── dags/                            # Airflow Orchestration Workflows
│   ├── iot_summary_analytics.py     # Phase 1: runs the batch summary job over Parquet files
│   └── streamflow_snowflake_pipeline.py  # Phase 2: runs Bronze → Silver → quality check → Gold in Snowflake
├── docker/                          # Custom container building blocks
│   └── airflow/
│       └── Dockerfile
├── jobs/                            # Code Base (PySpark, Redpanda, Schemas)
│   ├── consumers/
│   │   └── spark_iot_consumer.py    # Main streaming ingestion code
│   ├── producers/
│   │   ├── mock_iot_producer.py     # Continuous synthetic sensor stream script
│   │   └── inject_bad_events.py     # Synthetic bad-data generator for testing rejection handling
│   └── transformations/
│       └── iot_batch_summary.py     # SparkSQL script for time-window aggregates
├── Phase2/                          # Snowflake / enterprise analytics layer
│   └── sql/
│       ├── bronze.sql               # Bronze layer load logic
│       ├── silver.sql               # Silver layer validation, dedup, rejection handling
│       └── gold.sql                 # Star schema build (dimensions + fact table)
├── powerbi/                         # Power BI dashboard file (pending)
│   └── StreamFlow_Dashboard.pbix
├── storage/                         # Persistent Local Lakehouse Storage Volumes
│   ├── checkpoint/                  # Streaming state management storage
│   ├── raw/                         # Validated event Parquet output
│   ├── dlq/                         # Dead-Letter Queue (rejected records, with reason)
│   └── summary/                     # Phase 1 aggregated batch metrics
├── .env                             # Local secrets/config — never committed (see below)
├── .gitignore
├── README.md
├── docker-compose.yml
└── requirements.txt
```

## Quick Start — Phase 1 (streaming pipeline)

### 1. Start the whole stack
```bash
docker compose up -d
docker ps -a
```
Starts Redpanda, Spark, the producer, the consumer, and the full Airflow stack (Postgres, init, webserver, scheduler).

### 2. Watch it working
```bash
docker compose logs -f producer     # events being generated
docker compose logs -f consumer     # events being validated and written to storage
```

### 3. Confirm the Kafka topic exists
```bash
docker exec -it redpanda rpk topic list
```
Create it if missing:
```bash
docker exec -it redpanda rpk topic create smart-home.events --partitions 1 --replicas 1
```

### 4. Confirm data is landing
```bash
ls -la storage/raw/events
ls -la storage/dlq/events
```

### 5. Run the batch summary job
Open the Airflow UI at `http://localhost:8080` (login `admin` / `admin`), find `iot_summary_analytics`, and trigger it manually. Confirm output:
```bash
ls -la storage/summary/event_summary
ls -la storage/summary/metric_summary
ls -la storage/summary/room_summary
```

### 6. Shut everything down
```bash
docker compose down
```

## Quick Start — Phase 2 (Snowflake + Power BI)

### 1. Set up your `.env` file
This is never committed to git — create it yourself in the project root:
```
SNOWFLAKE_ACCOUNT=<your account identifier, e.g. erqxaau-ll02372>
SNOWFLAKE_USER=<your Snowflake username>
SNOWFLAKE_PASSWORD=<your Snowflake password>
PROJECT_ROOT=<absolute path to this project folder on your machine>
```
`PROJECT_ROOT` matters because the Airflow DAGs spin up sibling Docker containers on the host machine — it needs to be the real filesystem path to this project on whatever computer is running it, not a path inside a container.

### 2. Run the Snowflake pipeline through Airflow
With the stack up (`docker compose up -d`), open the Airflow UI, find `streamflow_snowflake_pipeline`, and trigger it. It runs six tasks automatically: checking source files, loading Bronze, running Silver (with validation and rejection handling), running an automated reconciliation check (Bronze count = Silver + Rejected count), building the Gold star schema, and a final summary step.

### 3. Verify the numbers
In Snowsight, or via any SQL client connected to `STREAMFLOW_DB.ANALYTICS`:
```sql
SELECT
  (SELECT COUNT(*) FROM BRONZE_EVENTS_RAW) AS bronze_count,
  (SELECT COUNT(*) FROM SILVER_EVENTS) AS silver_count,
  (SELECT COUNT(*) FROM SILVER_REJECTED_EVENTS) AS rejected_count,
  (SELECT COUNT(*) FROM FACT_EVENTS) AS fact_event_count;
```

### 4. Open the dashboard
Open `powerbi/StreamFlow_Dashboard.pbix` in Power BI Desktop. It connects live to Snowflake — you'll need valid credentials (server: `<account>.snowflakecomputing.com`, warehouse `STREAMFLOW_WH`, database `STREAMFLOW_DB`, schema `ANALYTICS`) to refresh the data.

## Known gotchas

**"Unable to infer schema for Parquet" after multiple consumer restarts.** Usually a stale streaming metadata log. Clear it and re-run:
```bash
rm -rf ./storage/raw/events/_spark_metadata
```
This only removes Spark's internal bookkeeping for exactly-once writes — it does not touch any actual `.parquet` data files.

**Batch job suddenly runs very slowly (minutes instead of seconds).** This usually means `storage/raw/events` has accumulated a large number of small files from continuous streaming, and reading them one-by-one becomes the bottleneck. Archive out older files to keep the active folder small:
```bash
mkdir -p storage/raw_archive
find storage/raw/events -name "*.parquet" -not -newermt "$(date +%Y-%m-%d)" -exec mv {} storage/raw_archive/ \;
```
Don't empty the folder completely — a glob matching zero files throws `Path does not exist` instead of succeeding, so leave at least a handful of files behind.

**Checkpoint and `_spark_metadata` are a matched pair.** Deleting one while leaving the other in place causes the consumer to fail on its next run with `[BATCH_METADATA_NOT_FOUND]`. If this happens, reset both sides together:
```bash
docker compose down
rm -rf ./storage/checkpoint/events ./storage/checkpoint/dlq
rm -rf ./storage/raw/events ./storage/dlq/events
docker compose up -d
```
Since the producer/consumer use `startingOffsets: earliest`, restarting after this reset re-reads everything currently in the Kafka topic and rebuilds storage from scratch — no underlying event data is lost, only the previously generated Parquet output (which regenerates automatically). This is not part of the normal run cycle — a regular stop/start resumes cleanly on its own.

**Keep the project folder out of any cloud-synced directory** (iCloud Drive, Desktop/Documents sync, Dropbox, OneDrive, etc.). Because the pipeline continuously generates and rewrites many small files, a cloud sync service actively watching that folder will compete with Docker for the same files and can slow every part of the pipeline to a crawl. Keep this project somewhere local-only, like `~/Projects`.

## Status

Both phases are functionally complete and verified end to end: the streaming pipeline runs clean, the Snowflake medallion architecture is built and orchestrated automatically through Airflow, all nine KPIs are validated against the warehouse, and the Power BI dashboard is built and connected live. The `.pbix` file is the one remaining item to add to this repo.

## Team

Built by the StreamFlow team as part of the Cognizant Data Engineering Program.

## Contributors

- **Issouf Diarrassouba** — Team Lead
- **Brain Tapia** 
- **Justin Vasquez** 
- **Daniel Li**