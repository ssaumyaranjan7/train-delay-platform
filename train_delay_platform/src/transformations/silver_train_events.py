# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: parsed, validated, deduplicated train events
# MAGIC
# MAGIC Reads the existing bronze table (pipeline setting `bronze.table`, default `workspace.train_delay.bronze_train_events`) and produces:
# MAGIC
# MAGIC | Table | Contents |
# MAGIC | --- | --- |
# MAGIC | `silver_positions` | `position_ping` events (location, speed, delay, weather, track status) |
# MAGIC | `silver_station_events` | `station_arrival` and `station_departure` events |
# MAGIC | `silver_journeys` | `journey_complete` events (final delay, used as labels) |
# MAGIC | `silver_alerts` | `network_alert` events (signal failure, maintenance, obstruction) |
# MAGIC | `silver_quarantine` | Any message that is not valid JSON, has an unknown type, or breaks a rule, with the reasons |
# MAGIC
# MAGIC Use this notebook as the source code of its own pipeline (bronze already exists in another pipeline), with catalog `workspace` and schema `train_delay`. It cannot run as a normal notebook.
# MAGIC
# MAGIC Bronze column names are matched flexibly: the raw JSON may be called `value`, `raw_value` or `payload`; Kafka metadata `partition`/`kafka_partition` and `offset`/`kafka_offset`; the ingest time `ingested_at` (falls back to `kafka_timestamp`, then the current time).
# MAGIC
# MAGIC Design notes:
# MAGIC * One shared parsing step (streaming table `silver_parsed_events`, parsed once and stored), then one table per event type.
# MAGIC * The same rules are used twice: as expectations (rows that fail are dropped from the table) and to explain why a row went to quarantine.
# MAGIC * Duplicates are removed on `event_id` within a watermark on `ingested_at` (processing time), not event time. The simulator's clock jumps whenever it restarts, so an event-time watermark could drop good data.

# COMMAND ----------

# --- CONFIG (pure python, no Spark) ---------------------------------------
# Everything in this cell is plain Python so it can be tested outside Databricks.

# Union of every field any event type can carry. Absent fields simply come out as null.
SCHEMA = {
    "event_id": "STRING", "event_type": "STRING", "event_time": "STRING",
    "train_no": "STRING", "train_name": "STRING", "train_type": "STRING",
    "direction": "STRING", "trip_date": "STRING", "trip_id": "STRING",
    "origin": "STRING", "destination": "STRING",
    "delay_minutes": "DOUBLE", "speed_kmph": "DOUBLE",
    "position": {"lat": "DOUBLE", "lon": "DOUBLE", "km_from_origin": "DOUBLE"},
    "last_station": "STRING", "next_station": "STRING",
    "next_station_scheduled_arrival": "STRING",
    "track": {"segment": "STRING", "speed_limit_kmph": "INT",
              "gap_to_train_ahead_km": "DOUBLE", "active_alert": "STRING"},
    "weather": {"temp_c": "DOUBLE", "rain_mm_h": "DOUBLE", "visibility_m": "INT"},
    "occupancy_percent": "INT",
    # station_arrival / station_departure
    "station": {"code": "STRING", "name": "STRING", "platform": "INT"},
    "scheduled_time": "STRING", "actual_time": "STRING", "dwell_minutes": "DOUBLE",
    # journey_complete
    "final_delay_minutes": "DOUBLE", "delayed_15_min": "BOOLEAN",
    "origin_delay_minutes": "DOUBLE", "scheduled_travel_minutes": "DOUBLE",
    "total_travel_minutes": "DOUBLE",
    # network_alert
    "alert_id": "STRING", "alert_type": "STRING", "status": "STRING",
    "segment": {"from": "STRING", "to": "STRING", "name": "STRING"},
    "speed_cap_kmph": "INT", "expected_clear_time": "STRING", "message": "STRING",
}


def ddl_type(node):
    if isinstance(node, dict):
        return "STRUCT<" + ", ".join(f"`{k}`: {ddl_type(v)}" for k, v in node.items()) + ">"
    return node


SCHEMA_DDL = ", ".join(f"`{k}` {ddl_type(v)}" for k, v in SCHEMA.items())

# silver column name -> path inside the JSON
FIELDS = {
    "event_id": "event_id", "event_type": "event_type",
    "train_no": "train_no", "train_name": "train_name", "train_type": "train_type",
    "direction": "direction", "trip_date": "trip_date", "trip_id": "trip_id",
    "origin": "origin", "destination": "destination",
    "delay_minutes": "delay_minutes", "speed_kmph": "speed_kmph",
    "lat": "position.lat", "lon": "position.lon", "km_from_origin": "position.km_from_origin",
    "last_station": "last_station", "next_station": "next_station",
    "track_segment": "track.segment", "speed_limit_kmph": "track.speed_limit_kmph",
    "gap_to_train_ahead_km": "track.gap_to_train_ahead_km", "active_alert": "track.active_alert",
    "temp_c": "weather.temp_c", "rain_mm_h": "weather.rain_mm_h",
    "visibility_m": "weather.visibility_m",
    "occupancy_percent": "occupancy_percent",
    "station_code": "station.code", "station_name": "station.name", "platform": "station.platform",
    "dwell_minutes": "dwell_minutes",
    "final_delay_minutes": "final_delay_minutes", "delayed_15_min": "delayed_15_min",
    "origin_delay_minutes": "origin_delay_minutes",
    "scheduled_travel_minutes": "scheduled_travel_minutes",
    "total_travel_minutes": "total_travel_minutes",
    "alert_id": "alert_id", "alert_type": "alert_type", "status": "status",
    "alert_from": "segment.from", "alert_to": "segment.to", "alert_segment": "segment.name",
    "speed_cap_kmph": "speed_cap_kmph", "message": "message",
}

# silver timestamp column -> JSON text field (ISO text with +05:30 offset, seconds or minutes precision)
TS_FIELDS = {
    "event_ts": "event_time",
    "scheduled_ts": "scheduled_time",
    "actual_ts": "actual_time",
    "next_station_sched_ts": "next_station_scheduled_arrival",
    "expected_clear_ts": "expected_clear_time",
}

LINEAGE = ["kafka_partition", "kafka_offset", "ingested_at"]

# Column names a bronze table may use, in order of preference.
BRONZE_CANDIDATES = {
    "value": ["value", "raw_value", "payload"],
    "partition": ["partition", "kafka_partition"],
    "offset": ["offset", "kafka_offset"],
}


def pick(columns, candidates):
    """First candidate name that exists in columns, or None."""
    for c in candidates:
        if c in columns:
            return c
    return None

TRAIN_TYPES = "'Vande Bharat','Superfast','Express','Passenger'"
STATIONS_IN = "'SC','WL','KMT','BZA','EE','RJY','SLO','AKP','VSKP'"

# Validation rules: name -> SQL condition that must be TRUE (NULL counts as failed).
POSITION_RULES = {
    "event_id_present": "event_id IS NOT NULL",
    "train_no_present": "train_no IS NOT NULL",
    "trip_id_present": "trip_id IS NOT NULL",
    "event_ts_valid": "event_ts IS NOT NULL",
    "known_train_type": f"train_type IN ({TRAIN_TYPES})",
    "known_direction": "direction IN ('UP','DOWN')",
    "speed_in_range": "speed_kmph BETWEEN 0 AND 140",
    "km_in_range": "km_from_origin BETWEEN 0 AND 700",
    "delay_in_range": "delay_minutes BETWEEN -120 AND 720",
    "location_in_corridor": "lat BETWEEN 15 AND 20 AND lon BETWEEN 77 AND 85",
    "occupancy_in_range": "occupancy_percent BETWEEN 0 AND 100",
}
STATION_RULES = {
    "event_id_present": "event_id IS NOT NULL",
    "train_no_present": "train_no IS NOT NULL",
    "trip_id_present": "trip_id IS NOT NULL",
    "event_ts_valid": "event_ts IS NOT NULL",
    "known_train_type": f"train_type IN ({TRAIN_TYPES})",
    "known_station": f"station_code IN ({STATIONS_IN})",
    "times_valid": "scheduled_ts IS NOT NULL AND actual_ts IS NOT NULL",
    "delay_in_range": "delay_minutes BETWEEN -120 AND 720",
}
JOURNEY_RULES = {
    "event_id_present": "event_id IS NOT NULL",
    "train_no_present": "train_no IS NOT NULL",
    "trip_date_present": "trip_date IS NOT NULL",
    "trip_id_present": "trip_id IS NOT NULL",
    "event_ts_valid": "event_ts IS NOT NULL",
    "final_delay_in_range": "final_delay_minutes BETWEEN -120 AND 720",
    "late_flag_present": "delayed_15_min IS NOT NULL",
    "travel_time_positive": "total_travel_minutes > 0 AND scheduled_travel_minutes > 0",
}
ALERT_RULES = {
    "event_id_present": "event_id IS NOT NULL",
    "alert_id_present": "alert_id IS NOT NULL",
    "event_ts_valid": "event_ts IS NOT NULL",
    "known_alert_type": "alert_type IN ('signal_failure','track_maintenance','obstruction_on_track')",
    "known_status": "status IN ('started','cleared')",
    "segment_present": "alert_segment IS NOT NULL",
}
RULES_BY_TYPE = {
    "position_ping": POSITION_RULES,
    "station_arrival": STATION_RULES,
    "station_departure": STATION_RULES,
    "journey_complete": JOURNEY_RULES,
    "network_alert": ALERT_RULES,
}

POSITION_COLS = [
    "event_id", "event_ts", "train_no", "train_name", "train_type", "direction", "trip_date", "trip_id",
    "origin", "destination", "delay_minutes", "speed_kmph", "lat", "lon", "km_from_origin",
    "last_station", "next_station", "next_station_sched_ts", "track_segment",
    "speed_limit_kmph", "gap_to_train_ahead_km", "active_alert",
    "temp_c", "rain_mm_h", "visibility_m", "occupancy_percent",
]
STATION_COLS = [
    "event_id", "event_ts", "event_type", "train_no", "train_name", "train_type", "direction",
    "trip_date", "trip_id", "station_code", "station_name", "platform", "scheduled_ts", "actual_ts",
    "delay_minutes", "dwell_minutes", "occupancy_percent",
]
JOURNEY_COLS = [
    "event_id", "event_ts", "train_no", "train_name", "train_type", "direction", "trip_date", "trip_id",
    "origin", "destination", "final_delay_minutes", "delayed_15_min", "origin_delay_minutes",
    "scheduled_travel_minutes", "total_travel_minutes",
]
ALERT_COLS = [
    "event_id", "event_ts", "alert_id", "alert_type", "status", "alert_from", "alert_to",
    "alert_segment", "speed_cap_kmph", "expected_clear_ts", "message",
]
# --- END CONFIG -------------------------------------------------------------

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

# The bronze table already exists (created by the bronze pipeline). Override with a
# pipeline setting named bronze.table if it lives somewhere else.
BRONZE_TABLE = spark.conf.get("bronze.table", "workspace.train_delay.bronze_train_events")


def read_bronze():
    """Stream the existing bronze table, with the columns silver needs under fixed names."""
    df = spark.readStream.table(BRONZE_TABLE)
    cols = df.columns
    chosen = {target: pick(cols, names) for target, names in BRONZE_CANDIDATES.items()}
    missing = [t for t, c in chosen.items() if c is None]
    if missing:
        raise ValueError(
            f"{BRONZE_TABLE} has no column for {missing}. Columns found: {cols}. "
            "Add the right names to BRONZE_CANDIDATES."
        )
    if "ingested_at" in cols:
        ingested = F.col("ingested_at")
    elif "kafka_timestamp" in cols:
        ingested = F.col("kafka_timestamp")
    else:
        ingested = F.current_timestamp()
    return df.select(
        F.col(chosen["value"]).cast("string").alias("value"),  # works for text or binary
        F.col(chosen["partition"]).alias("partition"),
        F.col(chosen["offset"]).alias("offset"),
        ingested.alias("ingested_at"),
    )


def ts_expr(src):
    """ISO text such as 2026-11-18T15:41:19+05:30 (or ...T16:16+05:30) to a timestamp; bad text gives null, never an error."""
    txt = f"replace(j.{src}, 'T', ' ')"
    return F.coalesce(
        F.expr(f"try_to_timestamp({txt}, 'yyyy-MM-dd HH:mm:ssXXX')"),
        F.expr(f"try_to_timestamp({txt}, 'yyyy-MM-dd HH:mmXXX')"),
    )


@dlt.table(
    name="silver_parsed_events",
    comment="All event types parsed once with one union schema. Stored, so the typed tables below do not re-read and re-parse bronze.",
    table_properties={"quality": "silver"},
    cluster_by=["event_type"],  # if your runtime rejects cluster_by, delete this line
)
def silver_parsed_events():
    raw = read_bronze().withColumn("j", F.from_json("value", SCHEMA_DDL))
    cols = [F.col(f"j.{path}").alias(name) for name, path in FIELDS.items()]
    cols += [ts_expr(src).alias(name) for name, src in TS_FIELDS.items()]
    cols += [
        F.col("j").isNotNull().alias("parse_ok"),
        F.col("value").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("ingested_at"),
    ]
    return raw.select(*cols)


# COMMAND ----------


def of_types(*event_types):
    """Parsed events of the given types, with duplicates removed.

    dropDuplicatesWithinWatermark keeps the first copy of each event_id seen within
    1 hour of ingestion. It needs Spark 3.5 or newer (Databricks serverless is fine).
    """
    cond = " OR ".join(f"event_type = '{t}'" for t in event_types)
    return (
        dlt.read_stream("silver_parsed_events")
        .filter(cond)
        .withWatermark("ingested_at", "1 hour")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


def with_time_parts(df):
    """Date and hour in Indian Standard Time, handy for grouping later."""
    ist = F.from_utc_timestamp("event_ts", "Asia/Kolkata")
    return df.withColumn("event_date_ist", F.to_date(ist)).withColumn("event_hour_ist", F.hour(ist))


# COMMAND ----------


@dlt.table(
    name="silver_positions",
    comment="Train position pings: location, speed, delay, weather and track status.",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(POSITION_RULES)
def silver_positions():
    return with_time_parts(of_types("position_ping").select(*POSITION_COLS, *LINEAGE))


# COMMAND ----------


@dlt.table(
    name="silver_station_events",
    comment="Station arrivals and departures with scheduled and actual times.",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(STATION_RULES)
def silver_station_events():
    return with_time_parts(
        of_types("station_arrival", "station_departure").select(*STATION_COLS, *LINEAGE)
    )


# COMMAND ----------


@dlt.table(
    name="silver_journeys",
    comment="One row per completed trip: final delay at the destination (training label).",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(JOURNEY_RULES)
def silver_journeys():
    return with_time_parts(of_types("journey_complete").select(*JOURNEY_COLS, *LINEAGE))


# COMMAND ----------


@dlt.table(
    name="silver_alerts",
    comment="Network alerts (signal failure, track maintenance, obstruction), started and cleared.",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(ALERT_RULES)
def silver_alerts():
    return with_time_parts(of_types("network_alert").select(*ALERT_COLS, *LINEAGE))


# COMMAND ----------


def failed_rules(rules):
    """Array with the name of every rule the row breaks (a NULL result counts as broken)."""
    checks = [
        F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(name)) for name, cond in rules.items()
    ]
    return F.filter(F.array(*checks), lambda x: x.isNotNull())


@dlt.table(
    name="silver_quarantine",
    comment="Messages that were not valid JSON, had an unknown type, or broke a rule, with the reasons.",
    table_properties={"quality": "silver"},
)
def silver_quarantine():
    reasons = F.when(~F.col("parse_ok"), F.array(F.lit("invalid_json")))
    for event_type, rules in RULES_BY_TYPE.items():
        reasons = reasons.when(F.col("event_type") == event_type, failed_rules(rules))
    reasons = reasons.otherwise(F.array(F.lit("unknown_event_type")))

    return (
        dlt.read_stream("silver_parsed_events")
        .withColumn("failed_rules", reasons)
        .filter(F.size("failed_rules") > 0)
        .select(
            "event_id", "event_type", "failed_rules", "raw_value",
            "kafka_partition", "kafka_offset", "ingested_at",
        )
        .withColumn("quarantined_at", F.current_timestamp())
    )
