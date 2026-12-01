
import os
import json
from pathlib import Path
from datetime import timezone

import psycopg

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)


# Configuration
BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-events")
NUM_SENSORS = int(os.getenv("NUM_SENSORS", "100"))
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "60 seconds")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "30 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "5 seconds")
CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION", "/checkpoints/postgres"
)


# Expected structure of incoming JSON events
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("_corrupt_record", StringType(), True),
])


def create_spark_session():
    """Initialize Spark Structured Streaming."""
    spark = (
        SparkSession.builder
        .appName("IoTSensorStreamProcessor")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_events(spark):
    """Read sensor events continuously from Kafka."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
    )


def parse_and_validate(raw_events):
    """Deserialize JSON and filter invalid sensor measurements."""
    events = (
        raw_events
        .select(
            F.try_parse_json(F.col("value").cast("string")).alias("document"),
            F.from_json(
                F.col("value").cast("string"),
                EVENT_SCHEMA
            ).alias("event")
        )
        .select("event.*", "document")
        .withColumn("event_time_text", F.col("event_time"))
        .withColumn(
            "event_time",
            F.try_to_timestamp(F.col("event_time"))
        )
    )

    valid_sensor_ids = [
        f"sensor-{number:03d}"
        for number in range(1, NUM_SENSORS + 1)
    ]

    return events.filter(
        F.col("_corrupt_record").isNull()
        & (F.schema_of_variant(F.try_variant_get("document", "$.event_id", "variant")) == "STRING")
        & (F.schema_of_variant(F.try_variant_get("document", "$.sensor_id", "variant")) == "STRING")
        & (F.schema_of_variant(F.try_variant_get("document", "$.event_time", "variant")) == "STRING")
        & F.schema_of_variant(F.try_variant_get("document", "$.temperature", "variant")).rlike(r"^(BIGINT|DOUBLE|DECIMAL\(.*\))$")
        & F.schema_of_variant(F.try_variant_get("document", "$.humidity", "variant")).rlike(r"^(BIGINT|DOUBLE|DECIMAL\(.*\))$")
        & F.col("event_time_text").rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|\+00:00)$")
        & F.col("event_id").isNotNull()
        & (F.length(F.trim(F.col("event_id"))) > 0)
        & F.col("sensor_id").isin(valid_sensor_ids)
        & F.col("event_time").isNotNull()
        & F.col("temperature").between(-40.0, 80.0)
        & F.col("humidity").between(0.0, 100.0)
    )


def aggregate_events(events):
    """Calculate statistics per sensor and event-time window."""
    return (
        events
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            F.window("event_time", WINDOW_DURATION),
            F.col("sensor_id")
        )
        .agg(
            F.count("*").alias("event_count"),
            F.avg("temperature").alias("avg_temperature"),
            F.min("temperature").alias("min_temperature"),
            F.max("temperature").alias("max_temperature"),
            F.avg("humidity").alias("avg_humidity"),
            F.min("humidity").alias("min_humidity"),
            F.max("humidity").alias("max_humidity"),
        )
        .select(
            "sensor_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_count",
            F.round("avg_temperature", 2).alias("avg_temperature"),
            "min_temperature",
            "max_temperature",
            F.round("avg_humidity", 2).alias("avg_humidity"),
            "min_humidity",
            "max_humidity",
        )
    )


def write_to_postgres(batch_df, batch_id):
    """Commit each batch atomically; replace cumulative values on replay."""
    rows = batch_df.collect()
    if not rows:
        return

    upsert_sql = """
        INSERT INTO public.sensor_aggregates (
            sensor_id, window_start, window_end, event_count,
            avg_temperature, min_temperature, max_temperature,
            avg_humidity, min_humidity, max_humidity
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (sensor_id, window_start, window_end)
        DO UPDATE SET
            event_count = EXCLUDED.event_count,
            avg_temperature = EXCLUDED.avg_temperature,
            min_temperature = EXCLUDED.min_temperature,
            max_temperature = EXCLUDED.max_temperature,
            avg_humidity = EXCLUDED.avg_humidity,
            min_humidity = EXCLUDED.min_humidity,
            max_humidity = EXCLUDED.max_humidity,
            updated_at = NOW()
    """

    # Spark returns naive datetimes in the Python process timezone (TZ=UTC).
    # Both the Spark SQL session and the database connection also use UTC.
    records = [
        (
            row.sensor_id,
            row.window_start.replace(tzinfo=timezone.utc),
            row.window_end.replace(tzinfo=timezone.utc),
            row.event_count,
            row.avg_temperature, row.min_temperature, row.max_temperature,
            row.avg_humidity, row.min_humidity, row.max_humidity,
        )
        for row in rows
    ]

    with psycopg.connect(
        host=os.getenv("DB_HOST", "database"),
        port=5432,
        dbname=os.getenv("DB_NAME", "iot_data"),
        user=os.getenv("DB_USER", "iot_writer"),
        password=os.environ["DB_PASSWORD"],
        connect_timeout=10,
        options="-c timezone=UTC",
    ) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(upsert_sql, records)

    # Only log batch metadata after the transaction has committed.
    print(f"Batch {batch_id}: {len(records)} aggregate rows written to PostgreSQL")


class ProgressRecorder(StreamingQueryListener):
    """Keep completed-batch evidence next to the checkpoint (no event payloads)."""
    def onQueryStarted(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        directory = Path(CHECKPOINT_LOCATION) / "observations"
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{progress['batchId']:020d}.json"
        temporary = target.with_suffix(".tmp")
        temporary.write_text(json.dumps(progress))
        temporary.replace(target)
        print("PROGRESS " + json.dumps(progress), flush=True)


def main():
    spark = create_spark_session()
    spark.streams.addListener(ProgressRecorder())

    raw_events = read_events(spark)
    valid_events = parse_and_validate(raw_events)
    aggregates = aggregate_events(valid_events)

    print("Starting IoT streaming processor")
    print(f"Kafka topic: {TOPIC}")
    print(f"Window duration: {WINDOW_DURATION}")
    print(f"Watermark delay: {WATERMARK_DELAY}")
    print(f"Trigger interval: {TRIGGER_INTERVAL}")

    query = (
        aggregates.writeStream
        .foreachBatch(write_to_postgres)
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
