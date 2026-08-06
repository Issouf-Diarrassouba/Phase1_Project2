# StreamFlow — Power BI DAX Measures

Documentation of every DAX measure used in the StreamFlow Power BI dashboard, built on top of the Snowflake Gold layer (`FACT_EVENTS`, `DIM_ENTITY`, `DIM_EVENT_TYPE`, `DIM_DATE`). Each measure mirrors one of the nine KPI SQL queries defined in `Phase2/sql/kpi_queries.sql` — the SQL queries are the source of truth used to validate that these DAX formulas compute the same numbers Snowflake does.

All measures are attached to the `FACT_EVENTS` table in the data model.

## 1. Total Events

```dax
Total Events = COUNT(FACT_EVENTS[EVENT_ID])
```
Total count of all valid events that made it through the pipeline. The core volume/health metric for the whole system.

**Validated value:** 4,011 (matches `SELECT COUNT(*) FROM FACT_EVENTS` in Snowflake)

## 2. Distinct Entities

```dax
Distinct Entities = DISTINCTCOUNT(FACT_EVENTS[entity_key])
```
Count of unique devices generating events (living room, bedroom, kitchen, hallway sensors).

**Validated value:** 4

## 3. Smoke Event Count

```dax
Smoke Event Count = CALCULATE([Total Events], DIM_EVENT_TYPE[event_type] = "smoke")
```
Count of events specifically classified as `smoke` — the headline safety-relevant KPI for this project.

**Validated value:** 810

## 4. Smoke Event Rate

```dax
Smoke Event Rate = DIVIDE([Smoke Event Count], [Total Events])
```
Smoke events as a proportion of all events. Uses `DIVIDE()` rather than `/` so it safely returns blank instead of erroring if `[Total Events]` is ever zero.

**Validated value:** 0.201945 (≈ 20.2%)

## 5. Events by Source

No dedicated measure — built by dragging `[Total Events]` onto a bar chart with `FACT_EVENTS[source]` (or `DIM_ENTITY[room]`, depending on the visual) on the axis. Power BI's native grouping handles the breakdown; no custom DAX needed.

**Validated value (by source):** `simulator` → 4,011 (currently trivial, since `source` is constant across all events today)

## 6. Events Over Time

No dedicated measure — `[Total Events]` on a line chart with `DIM_DATE[full_date]` on the axis.

**Validated value (sample date):** 2026-08-04 → 4,011 events

## 7. Avg Temperature

```dax
Avg Temperature = CALCULATE(AVERAGE(FACT_EVENTS[value]), DIM_EVENT_TYPE[event_type] = "temperature")
```
Average sensor reading across all `temperature` events.

## 8. Avg Battery Pct

```dax
Avg Battery Pct = CALCULATE(AVERAGE(FACT_EVENTS[value]), DIM_EVENT_TYPE[event_type] = "battery")
```
Average battery level across all `battery` events, expressed as a percentage.

**Validated value:** 50.426329114 (≈ 50.4%)

## 9. Low Battery Alerts

```dax
Low Battery Alerts = CALCULATE(
    [Total Events],
    DIM_EVENT_TYPE[event_type] = "battery",
    FACT_EVENTS[value] < 20
)
```
Count of battery events reporting a level under 20% — a proactive alerting metric, not just a passive average.

## 10. Events by Room

No dedicated measure — `[Total Events]` on a bar/column chart with `DIM_ENTITY[room]` on the axis.

## Validation approach

Every measure with a numeric result above was cross-checked against the equivalent query in `Phase2/sql/kpi_queries.sql` run directly in Snowsight. Matching values between the two confirms the Power BI data model (relationships between `FACT_EVENTS` and its three dimension tables) and the DAX logic are both correctly built on top of the Gold layer, not just superficially similar.

## Data model relationships these measures depend on

- `FACT_EVENTS[entity_key]` → `DIM_ENTITY[entity_key]` (one-to-many)
- `FACT_EVENTS[event_type_key]` → `DIM_EVENT_TYPE[event_type_key]` (one-to-many)
- `FACT_EVENTS[date_key]` → `DIM_DATE[date_key]` (one-to-many)

If any measure above returns unexpected results after a data refresh, check these three relationships first — a broken or duplicated relationship (e.g., from re-running the Gold build script without truncating first) causes join fan-out, which silently inflates every downstream count.

## Suggested visuals — question-to-chart mapping

Beyond the KPI cards above, here's a set of natural business questions this schema is built to answer, and the chart type that answers each one cleanly. Some of these are already on the dashboard; others (marked below) are good candidates to add if there's time.

**"What's the average value by event type, per entity?"**
Clustered/grouped bar chart. X-axis = `DIM_ENTITY.ROOM` or `ENTITY_ID`, split by `DIM_EVENT_TYPE.EVENT_TYPE`, Y-axis = average `FACT_EVENTS.VALUE`. This is exactly what the fact-to-dimension join is built for — two dimension attributes and one fact measure, no extra DAX needed beyond a plain `AVERAGE()`.

**"How does a reading trend over time for a given entity?"**
Line chart. X-axis = `DIM_DATE.FULL_DATE`, Y-axis = `VALUE`, filtered to one `ENTITY_ID` and `EVENT_TYPE`. This is the whole reason `DIM_DATE` exists instead of just using the raw timestamp — it lets you roll up by day/month/year cleanly. *(Already on the dashboard as "Events Over Time.")*

**"Which day of week has the most activity?"**
Bar chart, X-axis = `DIM_DATE.DAY_OF_WEEK`, Y-axis = count of `EVENT_ID`. A direct payoff of having `DAY_OF_WEEK` as its own column instead of deriving it every query — worth mentioning as a design decision if asked why `DIM_DATE` has that column at all. *(Not yet built — candidate addition.)*

**"What share of events are booleans vs. percentages vs. temperature readings?"**
Donut or stacked bar, sliced by `DIM_EVENT_TYPE.EVENT_GROUP` or `UNIT`. Part-to-whole comparison with a small number of categories — the textbook donut use case. *(Not yet built — candidate addition.)*

**"How many events got rejected, and why?"**
Bar chart, X-axis = `SILVER_REJECTED_EVENTS.REJECT_REASON`, Y-axis = count. A strong data-quality slice showing rejection reasons ranked — ties directly back to the audit-trail/DLQ design from Phase 1 and the synthetic bad-data test from Phase 2. *(Not yet built — strong candidate addition, good talking point.)*

**"Is the bronze-to-silver-to-gold pipeline actually keeping up, run over run?"**
Line chart, X-axis = `INGEST_RUN_ID` (or `LOADED_AT` if timestamped), Y-axis = row counts from `BRONZE_EVENTS_RAW` vs. `SILVER_EVENTS` vs. `SILVER_REJECTED_EVENTS` as separate series. A DataOps-style monitoring chart showing pipeline health over time, not just business data — pairs well with the `run_quality_checks` reconciliation task already built into `streamflow_snowflake_pipeline`. *(Not yet built — candidate addition.)*

**"Which room has the widest swing in a given reading?"**
Box plot or min/max range, grouped by `DIM_ENTITY.ROOM`. A step up from a plain average — shows spread, which is a good answer if someone asks "what if the average alone hides something." *(Not yet built — candidate addition, more advanced.)*

**If asked "what's a good dashboard for this data," the strongest single combination to lead with:** a line chart of trend over time (top), a bar chart of average value by room/entity (side), and a small donut of the rejected-vs-accepted split (corner) — one chart per question type, no redundancy.
