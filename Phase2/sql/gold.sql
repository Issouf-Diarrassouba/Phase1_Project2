-- ============================================================
-- STREAMFLOW PHASE 2 — GOLD LAYER
-- Star schema. Full refresh every run.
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