-- ============================================================
-- STREAMFLOW PHASE 2 — BRONZE LAYER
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