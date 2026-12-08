from pyspark.sql.functions import col, from_json
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType


EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("conversation_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("message", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("conversation-analytics-airflow-demo")
        .getOrCreate()
    )
    try:
        kafka_frame = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "redpanda:9092")
            .option("subscribe", "conversation-events")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )
        decoded_events = kafka_frame.select(
            from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event")
        )
        invalid_events = decoded_events.filter(
            col("event").isNull()
            | col("event.event_id").isNull()
            | col("event.conversation_id").isNull()
            | col("event.customer_id").isNull()
            | col("event.message").isNull()
            | col("event.timestamp").isNull()
        )
        invalid_count = invalid_events.count()
        if invalid_count:
            raise ValueError(
                f"Found {invalid_count} malformed event(s) in conversation-events."
            )

        event_frame = decoded_events.select("event.*")
        event_count = event_frame.count()
        if not event_count:
            raise ValueError(
                "No conversation events are available in the Kafka topic. "
                "Publish an event before triggering this DAG."
            )

        print(f"Consumed {event_count} conversation event(s) from Kafka.")
        customer_counts = event_frame.groupBy("customer_id").count().orderBy(
            "customer_id"
        )
        print("Conversation event counts by customer:")
        customer_counts.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
