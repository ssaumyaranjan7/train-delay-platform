# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: train delay analytics and ML features
# MAGIC
# MAGIC Reads the silver tables (already created by the silver pipeline) and builds nine gold tables.
# MAGIC Add this notebook as source code of its **own** Lakeflow Declarative Pipeline (catalog `workspace`, target schema `train_delay`).
# MAGIC Gold tables are materialized views: each refresh recomputes only what changed, and they are cheap to query.
# MAGIC
# MAGIC Pipeline setting (optional): `silver.schema` = schema that holds the silver tables, default `workspace.train_delay`.
# MAGIC
# MAGIC | Table | One row per | Used for |
# MAGIC |---|---|---|
# MAGIC | `gold_train_live_state` | trip (latest ping; filter `is_running = 1`) | live board, "where is my train" |
# MAGIC | `gold_active_alerts` | alert not yet cleared | live board |
# MAGIC | `gold_station_performance` | date, hour, station, train type | station dashboards |
# MAGIC | `gold_section_metrics` | date, hour, track segment | bottleneck analysis |
# MAGIC | `gold_daily_otp` | trip date, train type (+ `ALL`) | on-time performance (OTP) trend |
# MAGIC | `gold_train_punctuality` | train number | league table of trains |
# MAGIC | `gold_alert_impact` | alert | cost of signal failures, maintenance, obstructions |
# MAGIC | `gold_delay_features` | departure from a station | **ML training set**: will the train be 15+ min late at the next station? |
# MAGIC | `gold_delay_scoring_input` | departure still in transit | same features, no label: scored by the model into `gold_delay_predictions` |
# MAGIC
# MAGIC `gold_delay_features` only uses information known at departure time (no leakage). The label is `label_late_15`.
# MAGIC Alerts that stay uncleared for more than 24 hours (for example after a simulator restart) are ignored.

# COMMAND ----------

# --- CONFIG (SQL only, no Spark) ---------------------------------------------
# {S} is replaced by the silver schema. Everything here is tested outside Databricks.

ALERT_INTERVALS = """
alert_intervals AS (
  SELECT s.alert_id, s.alert_type, s.alert_segment, s.alert_from, s.alert_to,
         s.speed_cap_kmph, s.message, s.expected_clear_ts, s.started_ts, c.cleared_ts
  FROM (
    SELECT alert_id, MIN(alert_type) AS alert_type, MIN(alert_segment) AS alert_segment,
           MIN(alert_from) AS alert_from, MIN(alert_to) AS alert_to,
           MAX(speed_cap_kmph) AS speed_cap_kmph, MIN(message) AS message,
           MIN(expected_clear_ts) AS expected_clear_ts, MIN(event_ts) AS started_ts
    FROM {S}.silver_alerts WHERE status = 'started' GROUP BY alert_id
  ) s
  LEFT JOIN (
    SELECT alert_id, MIN(event_ts) AS cleared_ts
    FROM {S}.silver_alerts WHERE status = 'cleared' GROUP BY alert_id
  ) c ON c.alert_id = s.alert_id
)"""

LIVE_STATE = """
SELECT p.trip_id, p.train_no, p.train_name, p.train_type, p.direction, p.trip_date,
       p.origin, p.destination,
       p.event_ts AS last_seen_ts, p.delay_minutes, p.speed_kmph, p.lat, p.lon, p.km_from_origin,
       p.last_station, p.next_station, p.next_station_sched_ts,
       p.track_segment, p.speed_limit_kmph, p.gap_to_train_ahead_km, p.active_alert,
       p.occupancy_percent, p.rain_mm_h, p.visibility_m,
       CASE WHEN p.delay_minutes >= 15 THEN 'late'
            WHEN p.delay_minutes >= 5 THEN 'slightly_late'
            WHEN p.delay_minutes <= -5 THEN 'early'
            ELSE 'on_time' END AS delay_bucket,
       CASE WHEN j.trip_id IS NULL THEN 1 ELSE 0 END AS is_running
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY event_ts DESC) AS rn
  FROM {S}.silver_positions
) p
LEFT JOIN (SELECT DISTINCT trip_id FROM {S}.silver_journeys) j
  ON j.trip_id = p.trip_id
WHERE p.rn = 1
"""

ACTIVE_ALERTS = """
WITH """ + ALERT_INTERVALS + """
SELECT alert_id, alert_type, alert_segment, alert_from, alert_to, speed_cap_kmph,
       message, started_ts, expected_clear_ts
FROM alert_intervals
WHERE cleared_ts IS NULL
  AND unix_timestamp(started_ts) >=
      (SELECT MAX(unix_timestamp(event_ts)) FROM {S}.silver_alerts) - 86400
"""

STATION_PERFORMANCE = """
SELECT event_date_ist, event_hour_ist, station_code, station_name, train_type,
       arrivals, avg_arrival_delay_min, max_arrival_delay_min, late_15_arrivals,
       ROUND(100.0 * late_15_arrivals / NULLIF(arrivals, 0), 1) AS late_15_pct,
       avg_dwell_min, avg_occupancy_percent
FROM (
  SELECT event_date_ist, event_hour_ist, station_code, MIN(station_name) AS station_name, train_type,
         SUM(CASE WHEN event_type = 'station_arrival' THEN 1 ELSE 0 END) AS arrivals,
         ROUND(AVG(CASE WHEN event_type = 'station_arrival' THEN delay_minutes END), 1) AS avg_arrival_delay_min,
         MAX(CASE WHEN event_type = 'station_arrival' THEN delay_minutes END) AS max_arrival_delay_min,
         SUM(CASE WHEN event_type = 'station_arrival' AND delay_minutes >= 15 THEN 1 ELSE 0 END) AS late_15_arrivals,
         ROUND(AVG(CASE WHEN event_type = 'station_departure' THEN dwell_minutes END), 1) AS avg_dwell_min,
         ROUND(AVG(occupancy_percent), 1) AS avg_occupancy_percent
  FROM {S}.silver_station_events
  GROUP BY event_date_ist, event_hour_ist, station_code, train_type
) t
"""

SECTION_METRICS = """
SELECT event_date_ist, event_hour_ist, track_segment,
       COUNT(*) AS pings,
       COUNT(DISTINCT train_no) AS trains,
       ROUND(AVG(speed_kmph), 1) AS avg_speed_kmph,
       ROUND(AVG(speed_limit_kmph), 1) AS avg_speed_limit_kmph,
       ROUND(AVG(speed_kmph / NULLIF(speed_limit_kmph, 0)), 3) AS avg_speed_ratio,
       ROUND(AVG(delay_minutes), 1) AS avg_delay_min,
       ROUND(AVG(gap_to_train_ahead_km), 2) AS avg_gap_to_train_ahead_km,
       ROUND(100.0 * SUM(CASE WHEN active_alert IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_pings_with_alert,
       ROUND(AVG(rain_mm_h), 2) AS avg_rain_mm_h
FROM {S}.silver_positions
GROUP BY event_date_ist, event_hour_ist, track_segment
"""


def _otp(group_value):
    """Daily OTP for one train_type (or for all of them when group_value is 'ALL')."""
    type_col = "train_type" if group_value is None else "'ALL'"
    group_by = "trip_date, train_type" if group_value is None else "trip_date"
    return f"""
  SELECT trip_date, {type_col} AS train_type, COUNT(*) AS journeys,
         SUM(CASE WHEN delayed_15_min THEN 1 ELSE 0 END) AS delayed_15_journeys,
         ROUND(AVG(final_delay_minutes), 1) AS avg_final_delay_min,
         MAX(final_delay_minutes) AS max_final_delay_min,
         ROUND(AVG(origin_delay_minutes), 1) AS avg_origin_delay_min,
         ROUND(AVG(total_travel_minutes - scheduled_travel_minutes), 1) AS avg_overrun_min
  FROM {{S}}.silver_journeys
  GROUP BY {group_by}"""


DAILY_OTP = (
    "SELECT trip_date, train_type, journeys, delayed_15_journeys,\n"
    "       ROUND(100.0 * (journeys - delayed_15_journeys) / journeys, 1) AS otp_pct,\n"
    "       avg_final_delay_min, max_final_delay_min, avg_origin_delay_min, avg_overrun_min\n"
    "FROM (" + _otp(None) + "\n  UNION ALL" + _otp("ALL") + "\n) t"
)

TRAIN_PUNCTUALITY = """
SELECT train_no, MIN(train_name) AS train_name, MIN(train_type) AS train_type,
       COUNT(*) AS journeys,
       ROUND(100.0 * SUM(CASE WHEN delayed_15_min THEN 0 ELSE 1 END) / COUNT(*), 1) AS otp_pct,
       ROUND(AVG(final_delay_minutes), 1) AS avg_final_delay_min,
       MAX(final_delay_minutes) AS worst_final_delay_min,
       ROUND(AVG(origin_delay_minutes), 1) AS avg_origin_delay_min,
       ROUND(AVG(origin_delay_minutes - final_delay_minutes), 1) AS avg_delay_recovered_min,
       MAX(trip_date) AS last_trip_date
FROM {S}.silver_journeys
GROUP BY train_no
"""

ALERT_IMPACT = """
WITH """ + ALERT_INTERVALS + """,
hits AS (
  SELECT a.alert_id, p.trip_id, p.delay_minutes, p.speed_kmph
  FROM alert_intervals a
  JOIN {S}.silver_positions p
    ON p.track_segment = a.alert_segment
   AND unix_timestamp(p.event_ts) >= unix_timestamp(a.started_ts)
   AND (a.cleared_ts IS NULL OR unix_timestamp(p.event_ts) <= unix_timestamp(a.cleared_ts))
),
normal AS (
  SELECT track_segment, AVG(speed_kmph) AS normal_speed
  FROM {S}.silver_positions WHERE active_alert IS NULL GROUP BY track_segment
)
SELECT a.alert_id, a.alert_type, a.alert_segment, a.speed_cap_kmph, a.started_ts, a.cleared_ts,
       ROUND((unix_timestamp(a.cleared_ts) - unix_timestamp(a.started_ts)) / 60.0, 1) AS duration_min,
       COUNT(h.trip_id) AS pings_during_alert,
       COUNT(DISTINCT h.trip_id) AS trains_affected,
       ROUND(AVG(h.delay_minutes), 1) AS avg_delay_min_during,
       ROUND(AVG(h.speed_kmph), 1) AS avg_speed_kmph_during,
       ROUND(MAX(n.normal_speed), 1) AS normal_speed_kmph,
       ROUND(100.0 * (1 - AVG(h.speed_kmph) / NULLIF(MAX(n.normal_speed), 0)), 1) AS speed_drop_pct
FROM alert_intervals a
LEFT JOIN hits h ON h.alert_id = a.alert_id
LEFT JOIN normal n ON n.track_segment = a.alert_segment
GROUP BY a.alert_id, a.alert_type, a.alert_segment, a.speed_cap_kmph, a.started_ts, a.cleared_ts
"""

def _feature_query(scoring):
    """Training set (scoring=False) or the same features for departures still in transit (scoring=True)."""
    if scoring:
        dep_filter = ("event_type = 'station_departure' AND next_type IS NULL\n"
                      "    AND ts >= (SELECT MAX(unix_timestamp(event_ts)) FROM {S}.silver_positions) - 10800")
        extra_cte = """,
latest_ping AS (
  SELECT trip_id, ts_ping, next_station, next_station_sched_ts
  FROM (
    SELECT p.trip_id, unix_timestamp(p.event_ts) AS ts_ping, p.next_station, p.next_station_sched_ts,
           ROW_NUMBER() OVER (PARTITION BY p.trip_id ORDER BY p.event_ts DESC) AS rn
    FROM {S}.silver_positions p
  ) x WHERE rn = 1
)"""
        to_station = "lp.next_station AS to_station"
        run_min = "ROUND((unix_timestamp(lp.next_station_sched_ts) - unix_timestamp(d.scheduled_ts)) / 60.0, 1) AS scheduled_run_min"
        join = "JOIN latest_ping lp ON lp.trip_id = d.trip_id AND lp.ts_ping >= d.ts"
        label = ""
    else:
        dep_filter = "event_type = 'station_departure' AND next_type = 'station_arrival' AND next_delay IS NOT NULL"
        extra_cte = ""
        to_station = "d.next_station_code AS to_station"
        run_min = "ROUND((unix_timestamp(d.next_sched_ts) - unix_timestamp(d.scheduled_ts)) / 60.0, 1) AS scheduled_run_min"
        join = ""
        label = """,
       d.next_delay AS label_next_delay_min,
       CASE WHEN d.next_delay >= 15 THEN 1 ELSE 0 END AS label_late_15"""
    return """
WITH """ + ALERT_INTERVALS + """,
base AS (
  SELECT e.*, unix_timestamp(e.event_ts) AS ts FROM {S}.silver_station_events e
),
ordered AS (
  SELECT b.*,
         LEAD(event_type) OVER w AS next_type,
         LEAD(station_code) OVER w AS next_station_code,
         LEAD(delay_minutes) OVER w AS next_delay,
         LEAD(scheduled_ts) OVER w AS next_sched_ts,
         SUM(CASE WHEN event_type = 'station_arrival' THEN 1 ELSE 0 END) OVER sw AS arrivals_prev_hour
  FROM base b
  WINDOW w AS (PARTITION BY trip_id ORDER BY event_ts, event_type),
         sw AS (PARTITION BY station_code ORDER BY ts RANGE BETWEEN 3600 PRECEDING AND 1 PRECEDING)
),
dep AS (
  SELECT * FROM ordered
  WHERE """ + dep_filter + """
),
ping_feat AS (
  SELECT d.event_id,
         ROUND(AVG(p.speed_kmph), 1) AS avg_speed_15m,
         ROUND(AVG(p.speed_kmph / NULLIF(p.speed_limit_kmph, 0)), 3) AS speed_ratio_15m,
         MIN(p.gap_to_train_ahead_km) AS min_gap_ahead_km_15m,
         MAX(p.rain_mm_h) AS max_rain_mm_h_15m,
         MIN(p.visibility_m) AS min_visibility_m_15m,
         ROUND(AVG(p.temp_c), 1) AS avg_temp_c_15m,
         MAX(CASE WHEN p.active_alert IS NOT NULL THEN 1 ELSE 0 END) AS alert_seen_15m
  FROM dep d
  JOIN {S}.silver_positions p
    ON p.trip_id = d.trip_id
   AND unix_timestamp(p.event_ts) BETWEEN d.ts - 900 AND d.ts
  GROUP BY d.event_id
),
alert_feat AS (
  SELECT d.event_id, COUNT(*) AS alerts_active
  FROM dep d
  JOIN alert_intervals a
    ON d.ts >= unix_timestamp(a.started_ts)
   AND d.ts - unix_timestamp(a.started_ts) < 86400
   AND (a.cleared_ts IS NULL OR d.ts < unix_timestamp(a.cleared_ts))
  GROUP BY d.event_id
)""" + extra_cte + """
SELECT d.event_id, d.trip_id, d.train_no, d.train_name, d.train_type, d.direction, d.trip_date,
       d.event_ts AS departed_ts, d.event_date_ist, d.event_hour_ist,
       dayofweek(d.event_date_ist) AS day_of_week,
       d.station_code AS from_station, """ + to_station + """,
       d.delay_minutes AS dep_delay_min,
       d.dwell_minutes,
       d.occupancy_percent,
       """ + run_min + """,
       COALESCE(d.arrivals_prev_hour, 0) - CASE WHEN d.dwell_minutes IS NOT NULL THEN 1 ELSE 0 END AS other_arrivals_prev_hour,
       pf.avg_speed_15m, pf.speed_ratio_15m, pf.min_gap_ahead_km_15m,
       pf.max_rain_mm_h_15m, pf.min_visibility_m_15m, pf.avg_temp_c_15m,
       COALESCE(pf.alert_seen_15m, 0) AS alert_seen_15m,
       COALESCE(af.alerts_active, 0) AS alerts_active_network""" + label + """
FROM dep d
""" + join + """
LEFT JOIN ping_feat pf ON pf.event_id = d.event_id
LEFT JOIN alert_feat af ON af.event_id = d.event_id
"""


DELAY_FEATURES = _feature_query(scoring=False)
DELAY_SCORING_INPUT = _feature_query(scoring=True)

# table name -> (comment, SQL)
GOLD_TABLES = {
    "gold_train_live_state": ("Latest known state of every train, with a running/finished flag.", LIVE_STATE),
    "gold_active_alerts": ("Network alerts that have started and not yet cleared.", ACTIVE_ALERTS),
    "gold_station_performance": ("Arrival delay, late share and dwell time per station, hour and train type.", STATION_PERFORMANCE),
    "gold_section_metrics": ("Speed, delay and spacing per track segment and hour.", SECTION_METRICS),
    "gold_daily_otp": ("On-time performance (arrival less than 15 min late) per trip date and train type.", DAILY_OTP),
    "gold_train_punctuality": ("Per train number: on-time share, average delay, delay recovered en route.", TRAIN_PUNCTUALITY),
    "gold_alert_impact": ("Per alert: duration, trains affected, delay and speed drop while it was active.", ALERT_IMPACT),
    "gold_delay_features": ("ML training set: one row per departure, label_late_15 = 15+ min late at the next station.", DELAY_FEATURES),
    "gold_delay_scoring_input": ("Same features for departures still in transit (next arrival not yet happened), to be scored by the model.", DELAY_SCORING_INPUT),
}
# --- END CONFIG ---------------------------------------------------------------

# COMMAND ----------

import dlt

SILVER = spark.conf.get("silver.schema", "workspace.train_delay")


def define(name, comment, sql):
    """Register one gold table (a materialized view) from a SQL query."""

    @dlt.table(name=name, comment=comment, table_properties={"quality": "gold"})
    def _table():
        return spark.sql(sql.replace("{S}", SILVER))

    return _table


for _name, (_comment, _sql) in GOLD_TABLES.items():
    define(_name, _comment, _sql)
