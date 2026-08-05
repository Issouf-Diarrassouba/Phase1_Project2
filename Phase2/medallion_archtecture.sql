-- ============================================================
-- STREAMFLOW PHASE 2 — SNOWFLAKE SETUP
-- Safe to re-run in full at any time (idempotent)
-- ============================================================

-- Base environment (only creates if missing, so always safe)
CREATE WAREHOUSE IF NOT EXISTS STREAMFLOW_WH WITH WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;
CREATE DATABASE IF NOT EXISTS STREAMFLOW_DB;
CREATE SCHEMA IF NOT EXISTS STREAMFLOW_DB.ANALYTICS;
CREATE FILE FORMAT IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.PARQUET_FORMAT TYPE = PARQUET;
CREATE STAGE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.STREAMFLOW_STAGE
  FILE_FORMAT = STREAMFLOW_DB.ANALYTICS.PARQUET_FORMAT;

-- ============================================================
-- BRONZE — raw payload, untouched. COPY INTO auto-skips files
-- ============================================================
CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW (
  raw_payload VARIANT,
  source_file STRING,
  stream_topic STRING,
  ingest_run_id STRING,
  loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW (raw_payload, source_file, stream_topic, ingest_run_id, loaded_at)
FROM (
    SELECT
        $1 AS raw_payload,
        METADATA$FILENAME AS source_file,
        'smart-home.events' AS stream_topic,
        'local_001' AS ingest_run_id,
        CURRENT_TIMESTAMP() AS loaded_at
    FROM @STREAMFLOW_DB.ANALYTICS.STREAMFLOW_STAGE
)
FILE_FORMAT = (FORMAT_NAME = 'STREAMFLOW_DB.ANALYTICS.PARQUET_FORMAT')
PATTERN = '.*\\.parquet';

SELECT COUNT(*) AS bronze_row_count FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW;

-- Quick visual checks (optional — Chart tab under results in Snowsight)
SELECT raw_payload:event_type::STRING AS event_type, COUNT(*) AS event_count
FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW
GROUP BY event_type
ORDER BY event_count DESC;

SELECT DATE_TRUNC('hour', raw_payload:event_ts::TIMESTAMP_NTZ) AS event_hour, COUNT(*) AS event_count
FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW
GROUP BY event_hour
ORDER BY event_hour;

SELECT raw_payload, source_file, loaded_at
FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW
LIMIT 20;

-- ============================================================
-- ONE-TIME ONLY: synthetic bad records to prove the rejection
-- path works. Do NOT rerun this block repeatedly — it appends
-- duplicate test rows into Bronze every time it runs.
-- ============================================================
INSERT INTO STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW (raw_payload, source_file, stream_topic, ingest_run_id, loaded_at)
SELECT PARSE_JSON(v), 'synthetic_test_data', 'smart-home.events', 'test_run_001', CURRENT_TIMESTAMP()
FROM (
  SELECT '{"event_id": null, "event_type": "temperature", "event_ts": "2026-08-04T18:00:00+00:00", "device_id": "dev_101", "room": "living_room", "source": "simulator", "value": 72.5, "unit": "F"}' AS v
  UNION ALL SELECT '{"event_id": "test-002", "event_type": null, "event_ts": "2026-08-04T18:00:01+00:00", "device_id": "dev_102", "room": "bedroom", "source": "simulator", "value": 30.0, "unit": "%"}'
  UNION ALL SELECT '{"event_id": "test-003", "event_type": "humidity", "event_ts": null, "device_id": "dev_201", "room": "kitchen", "source": "simulator", "value": 45.0, "unit": "%"}'
  UNION ALL SELECT '{"event_id": "test-004", "event_type": "smoke", "event_ts": "2026-08-04T18:00:03+00:00", "device_id": "dev_301", "room": "hallway", "source": null, "value": 1.0, "unit": "Boolean"}'
);

SELECT COUNT(*) FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW WHERE ingest_run_id = 'test_run_001';

-- ============================================================
-- SILVER — typed, deduplicated events + rejected records.
-- Full refresh every run: truncate first, then rebuild.
-- Note: null-checks are cast to ::STRING first — Snowflake
-- treats a JSON "null" value differently from true SQL NULL,
-- and an uncast IS NULL check silently misses JSON nulls.
-- ============================================================
CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS (
  event_id STRING,
  event_type STRING,
  entity_id STRING,
  event_ts TIMESTAMP_NTZ,
  event_date DATE,
  source STRING,
  payload VARIANT,
  stream_topic STRING,
  ingest_run_id STRING,
  loaded_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.SILVER_REJECTED_EVENTS (
  raw_payload VARIANT,
  reject_reason STRING,
  source_file STRING,
  stream_topic STRING,
  ingest_run_id STRING,
  loaded_at TIMESTAMP_NTZ
);

TRUNCATE TABLE STREAMFLOW_DB.ANALYTICS.SILVER_REJECTED_EVENTS;
TRUNCATE TABLE STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS;

INSERT INTO STREAMFLOW_DB.ANALYTICS.SILVER_REJECTED_EVENTS (raw_payload, reject_reason, source_file, stream_topic, ingest_run_id, loaded_at)
SELECT
    raw_payload,
    CASE
        WHEN raw_payload:event_id::STRING IS NULL THEN 'missing event_id'
        WHEN raw_payload:event_type::STRING IS NULL THEN 'missing event_type'
        WHEN raw_payload:event_ts::STRING IS NULL THEN 'missing event_ts'
        WHEN raw_payload:source::STRING IS NULL THEN 'missing source'
        ELSE 'unknown validation failure'
    END AS reject_reason,
    source_file, stream_topic, ingest_run_id, loaded_at
FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW
WHERE raw_payload:event_id::STRING IS NULL
   OR raw_payload:event_type::STRING IS NULL
   OR raw_payload:event_ts::STRING IS NULL
   OR raw_payload:source::STRING IS NULL;

INSERT INTO STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS (event_id, event_type, entity_id, event_ts, event_date, source, payload, stream_topic, ingest_run_id, loaded_at)
SELECT event_id, event_type, entity_id, event_ts, event_date, source, payload, stream_topic, ingest_run_id, loaded_at
FROM (
    SELECT
        raw_payload:event_id::STRING AS event_id,
        raw_payload:event_type::STRING AS event_type,
        raw_payload:device_id::STRING AS entity_id,
        raw_payload:event_ts::TIMESTAMP_NTZ AS event_ts,
        raw_payload:event_ts::DATE AS event_date,
        raw_payload:source::STRING AS source,
        raw_payload AS payload,
        stream_topic, ingest_run_id, loaded_at,
        ROW_NUMBER() OVER (PARTITION BY raw_payload:event_id ORDER BY loaded_at DESC) AS rn
    FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW
    WHERE raw_payload:event_id::STRING IS NOT NULL
      AND raw_payload:event_type::STRING IS NOT NULL
      AND raw_payload:event_ts::STRING IS NOT NULL
      AND raw_payload:source::STRING IS NOT NULL
)
WHERE rn = 1;

SELECT
  (SELECT COUNT(*) FROM STREAMFLOW_DB.ANALYTICS.BRONZE_EVENTS_RAW) AS bronze_count,
  (SELECT COUNT(*) FROM STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS) AS silver_count,
  (SELECT COUNT(*) FROM STREAMFLOW_DB.ANALYTICS.SILVER_REJECTED_EVENTS) AS rejected_count;

-- ============================================================
-- GOLD — star schema. Full refresh every run.
-- ============================================================
CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.DIM_ENTITY (
  entity_key NUMBER AUTOINCREMENT,
  entity_id STRING,
  room STRING,
  PRIMARY KEY (entity_key)
);

CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE (
  event_type_key NUMBER AUTOINCREMENT,
  event_type STRING,
  event_group STRING,
  PRIMARY KEY (event_type_key)
);

CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.DIM_DATE (
  date_key NUMBER,
  full_date DATE,
  year NUMBER,
  month NUMBER,
  day NUMBER,
  day_of_week STRING,
  PRIMARY KEY (date_key)
);

CREATE TABLE IF NOT EXISTS STREAMFLOW_DB.ANALYTICS.FACT_EVENTS (
  event_key NUMBER AUTOINCREMENT,
  event_id STRING,
  entity_key NUMBER,
  event_type_key NUMBER,
  date_key NUMBER,
  event_ts TIMESTAMP_NTZ,
  source STRING,
  value FLOAT,
  unit STRING,
  ingest_run_id STRING,
  PRIMARY KEY (event_key)
);

TRUNCATE TABLE STREAMFLOW_DB.ANALYTICS.DIM_ENTITY;
TRUNCATE TABLE STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE;
TRUNCATE TABLE STREAMFLOW_DB.ANALYTICS.DIM_DATE;
TRUNCATE TABLE STREAMFLOW_DB.ANALYTICS.FACT_EVENTS;

INSERT INTO STREAMFLOW_DB.ANALYTICS.DIM_ENTITY (entity_id, room)
SELECT DISTINCT entity_id, payload:room::STRING AS room
FROM STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS;

INSERT INTO STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE (event_type, event_group)
SELECT DISTINCT event_type,
  CASE
    WHEN event_type IN ('smoke','motion') THEN 'safety'
    WHEN event_type IN ('temperature','humidity') THEN 'environmental'
    WHEN event_type = 'battery' THEN 'device_health'
    ELSE 'other'
  END AS event_group
FROM STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS;

INSERT INTO STREAMFLOW_DB.ANALYTICS.DIM_DATE (date_key, full_date, year, month, day, day_of_week)
SELECT DISTINCT
  TO_NUMBER(TO_CHAR(event_date, 'YYYYMMDD')) AS date_key,
  event_date, YEAR(event_date), MONTH(event_date), DAY(event_date), DAYNAME(event_date)
FROM STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS;

INSERT INTO STREAMFLOW_DB.ANALYTICS.FACT_EVENTS (event_id, entity_key, event_type_key, date_key, event_ts, source, value, unit, ingest_run_id)
SELECT
  s.event_id, de.entity_key, det.event_type_key,
  TO_NUMBER(TO_CHAR(s.event_date, 'YYYYMMDD')) AS date_key,
  s.event_ts, s.source,
  s.payload:value::FLOAT AS value,
  s.payload:unit::STRING AS unit,
  s.ingest_run_id
FROM STREAMFLOW_DB.ANALYTICS.SILVER_EVENTS s
JOIN STREAMFLOW_DB.ANALYTICS.DIM_ENTITY de ON s.entity_id = de.entity_id
JOIN STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE det ON s.event_type = det.event_type;

SELECT COUNT(*) AS fact_event_count FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS;