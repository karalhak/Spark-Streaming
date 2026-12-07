from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from utils.schema import transaction_schema


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession (configured with the Kafka connector package)
    spark = (
        SparkSession.builder
        .appName("KafkaToSparkStructuredStreaming")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # TODO 3: Define Kafka connection parameters
    kafka_bootstrap_servers = "localhost:9092"
    kafka_topic = "transactions"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    raw_kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    # TODO 5: Inspect the schema of the streaming DataFrame
    print("=== Raw Kafka Streaming DataFrame Schema ===")
    raw_kafka_df.printSchema()

    # TODO 6: Convert the Kafka message value from bytes to string and parse JSON
    parsed_df = (
        raw_kafka_df
        .selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_str", "topic", "partition", "offset")
        .select(from_json(col("json_str"), transaction_schema).alias("data"))
        .select("data.*")
    )

    print("=== Parsed Transaction Streaming DataFrame Schema ===")
    parsed_df.printSchema()

    # TODO 7: Apply a simple transformation (filter high-value transactions > $200)
    high_value_df = (
        parsed_df
        .filter(col("amount") > 200.0)
        .select("transaction_id", "user_id", "amount", "timestamp")
    )

    # TODO 8: Write the streaming output to console (micro-batches every 3 seconds)
    query = (
        high_value_df.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="3 seconds")
        .start()
    )

    # TODO 9: Keep the streaming query running
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping Spark Streaming query...")
    finally:
        # TODO 10: Gracefully stop the Spark session
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
