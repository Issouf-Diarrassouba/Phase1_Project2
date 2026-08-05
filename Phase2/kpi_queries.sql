-- ============================================================
-- STREAMFLOW PHASE 2 — KPI QUERIES
-- Business KPIs derived from the Gold layer (FACT_EVENTS + dims).
-- ============================================================

-- 1. Total Events — overall pipeline volume
SELECT COUNT(*) AS total_events FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS;

-- 2. Distinct Entities — how many devices are reporting
SELECT COUNT(DISTINCT entity_key) AS distinct_entities FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS;

-- 3. Key Event Count — headline safety metric (smoke detections)
SELECT COUNT(*) AS smoke_event_count
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f
JOIN STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE det ON f.event_type_key = det.event_type_key
WHERE det.event_type = 'smoke';

-- 4. Event Rate — fraction of all activity that is safety-relevant
SELECT
  (SELECT COUNT(*) FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f JOIN STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE det ON f.event_type_key = det.event_type_key WHERE det.event_type = 'smoke')
  / (SELECT COUNT(*) FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS) AS smoke_event_rate;

-- 5. Events by Source — required by spec, source is
-- always "simulator" in this dataset
SELECT source, COUNT(*) AS event_count
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS
GROUP BY source
ORDER BY event_count DESC;

-- 6. Events Over Time — daily trend
SELECT d.full_date, COUNT(*) AS event_count
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f
JOIN STREAMFLOW_DB.ANALYTICS.DIM_DATE d ON f.date_key = d.date_key
GROUP BY d.full_date
ORDER BY d.full_date;

-- 7. Domain Metrics — payload-derived measures
SELECT AVG(f.value) AS avg_temperature_f
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f
JOIN STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE det ON f.event_type_key = det.event_type_key
WHERE det.event_type = 'temperature';

SELECT AVG(f.value) AS avg_battery_pct
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f
JOIN STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE det ON f.event_type_key = det.event_type_key
WHERE det.event_type = 'battery';

-- ============================================================
-- ADDITIONAL KPIs 
-- ============================================================

-- 8. Events by Room — which room generates the most activity

SELECT dd.room, COUNT(*) AS event_count
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f
JOIN STREAMFLOW_DB.ANALYTICS.DIM_ENTITY dd ON f.entity_key = dd.entity_key
GROUP BY dd.room
ORDER BY event_count DESC;

-- 9. Low-Battery Alert Count
-- (devices reporting under 20% battery)
SELECT COUNT(*) AS low_battery_alerts
FROM STREAMFLOW_DB.ANALYTICS.FACT_EVENTS f
JOIN STREAMFLOW_DB.ANALYTICS.DIM_EVENT_TYPE det ON f.event_type_key = det.event_type_key
WHERE det.event_type = 'battery' AND f.value < 20;