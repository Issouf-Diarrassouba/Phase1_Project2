-- ============================================================
-- STREAMFLOW PHASE 2 — SILVER LAYER
-- Typed, deduplicated events + rejected records.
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