from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    lower,
    sum as spark_sum,
    to_timestamp,
    window,
    count,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


KAFKA_SERVERS = "kafka:29092"

ORDERS_TOPIC = "ecommerce.orders.v1"
PAYMENTS_TOPIC = "ecommerce.payments.v1"

LAKEHOUSE = "/app/data/recovery/v3"
CHECKPOINTS = "/app/data/checkpoints/v3"

WATERMARK = "2 minutes"


def order_schema():
    return StructType([
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_timestamp", StringType()),
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("sku", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("currency", StringType()),
        StructField("channel", StringType()),
        StructField("order_status", StringType()),
    ])


def payment_schema():
    return StructType([
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_timestamp", StringType()),
        StructField("payment_id", StringType()),
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("currency", StringType()),
        StructField("payment_method", StringType()),
        StructField("payment_status", StringType()),
    ])


def build_spark_session():
    return (
        SparkSession.builder
        .appName("EcommerceRealTimeLakehouse")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_kafka(spark, topic):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 65)
    print("STARTING E-COMMERCE REAL-TIME LAKEHOUSE PIPELINE")
    print("=" * 65)
    print("Kafka starting offsets: earliest")
    print(f"Checkpoint version: {CHECKPOINTS}")
    print(f"Event-time watermark: {WATERMARK}")

    orders_kafka = read_kafka(spark, ORDERS_TOPIC)
    payments_kafka = read_kafka(spark, PAYMENTS_TOPIC)

    # BRONZE: preserve the original Kafka messages and metadata.
    bronze_orders = orders_kafka.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("message_key"),
        col("value").cast("string").alias("raw_payload"),
        current_timestamp().alias("ingested_at"),
    )

    bronze_payments = payments_kafka.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("message_key"),
        col("value").cast("string").alias("raw_payload"),
        current_timestamp().alias("ingested_at"),
    )

    bronze_events = bronze_orders.unionByName(bronze_payments)

    bronze_query = (
        bronze_events.writeStream
        .queryName("bronze_events_v3")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{LAKEHOUSE}/bronze/events")
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_events")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # SILVER ORDERS: parse, validate, deduplicate and standardize.
    parsed_orders = orders_kafka.select(
        from_json(
            col("value").cast("string"),
            order_schema()
        ).alias("data")
    ).select("data.*")

    silver_orders = (
        parsed_orders
        .withColumn("event_ts", to_timestamp("event_timestamp"))
        .filter(
            col("event_id").isNotNull()
            & col("order_id").isNotNull()
            & col("event_ts").isNotNull()
            & (col("quantity") > 0)
            & (col("total_amount") >= 0)
        )
        .withWatermark("event_ts", WATERMARK)
        .dropDuplicates(["event_id"])
        .select(
            "order_id",
            "customer_id",
            "sku",
            "product_name",
            "category",
            "quantity",
            "unit_price",
            col("total_amount").cast("decimal(12,2)").alias("order_amount"),
            "currency",
            "channel",
            lower(col("order_status")).alias("order_status"),
            "event_ts",
        )
    )

    silver_orders_query = (
        silver_orders.writeStream
        .queryName("silver_orders_v3")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{LAKEHOUSE}/silver/orders")
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_orders")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # SILVER PAYMENTS: parse, validate, deduplicate and standardize.
    parsed_payments = payments_kafka.select(
        from_json(
            col("value").cast("string"),
            payment_schema()
        ).alias("data")
    ).select("data.*")

    silver_payments = (
        parsed_payments
        .withColumn("payment_ts", to_timestamp("event_timestamp"))
        .filter(
            col("event_id").isNotNull()
            & col("payment_id").isNotNull()
            & col("order_id").isNotNull()
            & col("payment_ts").isNotNull()
            & (col("amount") >= 0)
        )
        .withWatermark("payment_ts", WATERMARK)
        .dropDuplicates(["event_id"])
        .select(
            "payment_id",
            "order_id",
            "customer_id",
            col("amount").cast("decimal(12,2)").alias("payment_amount"),
            "currency",
            "payment_method",
            lower(col("payment_status")).alias("payment_status"),
            "payment_ts",
        )
    )

    silver_payments_query = (
        silver_payments.writeStream
        .queryName("silver_payments_v3")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{LAKEHOUSE}/silver/payments")
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_payments")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # GOLD: one-minute payment metrics grouped by payment status.
    gold_metrics = (
        silver_payments
        .groupBy(
            window(col("payment_ts"), "1 minute"),
            col("payment_status"),
        )
        .agg(
            count("payment_id").alias("payment_count"),
            spark_sum("payment_amount").alias("total_amount"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "payment_status",
            "payment_count",
            "total_amount",
        )
    )

    gold_query = (
        gold_metrics.writeStream
        .queryName("gold_payment_metrics_v3")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{LAKEHOUSE}/gold/payment_metrics_1m")
        .option(
            "checkpointLocation",
            f"{CHECKPOINTS}/gold_payment_metrics_1m"
        )
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("\nAll four streaming queries have started:")
    for query in spark.streams.active:
        print(f" - {query.name}: {query.id}")

    print("\nPipeline is running. Waiting for termination...")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
