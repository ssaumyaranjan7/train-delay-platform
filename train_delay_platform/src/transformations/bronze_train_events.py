# Lakeflow Declarative Pipelines (DLT) - BRONZE layer for the train delay project
#
# One streaming table that stores every Kafka message exactly as received.
# No parsing here: if later layers have a bug, replay from this table.
#
# Pipeline settings (Configuration section of the pipeline) - all optional:
#   kafka.bootstrap = 129.225.103.37:9092
#   kafka.topic     = train_events
#   kafka.user      = saumya
# Secret (create once with the Databricks CLI):
#   scope "kafka", key "password"

import dlt
from pyspark.sql.functions import col, current_timestamp, get_json_object

KAFKA_SECRET_SCOPE = "kafka"
PASSWORD_KEY = "password"  # change if your secret key has another name


def secret(key, default=None):
    """Read a secret, or return the default if the key does not exist."""
    try:
        return dbutils.secrets.get(scope=KAFKA_SECRET_SCOPE, key=key)
    except Exception:
        return default


BOOTSTRAP = spark.conf.get("kafka.bootstrap", "129.225.103.37:9092")
TOPIC = spark.conf.get("kafka.topic", "train_events")
USER = spark.conf.get("kafka.user", secret("username", "saumya"))
PASSWORD = secret(PASSWORD_KEY)
if PASSWORD is None:
    keys = [s.key for s in dbutils.secrets.list(KAFKA_SECRET_SCOPE)]
    raise ValueError(
        f"Secret '{PASSWORD_KEY}' not found in scope '{KAFKA_SECRET_SCOPE}'. "
        f"Keys that exist: {keys}. Set PASSWORD_KEY to the right one."
    )

# Serverless runtime uses the shaded Kafka client, so the JAAS module class
# needs the kafkashaded. prefix:
JAAS = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="{USER}" password="{PASSWORD}";'
)


@dlt.table(
    name="bronze_train_events",
    comment="Raw train events from Kafka topic train_events, unparsed.",
    table_properties={"quality": "bronze"},
    cluster_by=["event_type"],  # if your runtime rejects cluster_by, delete this line
)
def bronze_train_events():
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")   # only used on the very first run
        .option("maxOffsetsPerTrigger", 20000)  # keeps the first big backlog manageable
        .option("failOnDataLoss", "false")
        .option("kafka.security.protocol", "SASL_PLAINTEXT")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", JAAS)
        .option("kafka.request.timeout.ms", "60000")
        .load()
        .select(
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("value"),          # the raw JSON text
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            get_json_object(col("value").cast("string"), "$.event_type").alias("event_type"),  # a lookup, not parsing
            current_timestamp().alias("ingested_at"),
        )
    )
