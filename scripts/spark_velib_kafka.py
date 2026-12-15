#!/usr/bin/env python3
"""Transforme les instantanés Kafka, calcule les fenêtres de 5 min et écrit dans MongoDB."""

import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
MONGO_URI = os.getenv(
    "MONGO_URI", "mongodb://localhost:27017/velib.station_snapshots"
)
DATABASE = "velib"
SNAPSHOTS_COLLECTION = "station_snapshots"
METRICS_COLLECTION = "availability_5m"
CHECKPOINT_ROOT = os.getenv(
    "SPARK_CHECKPOINT_ROOT", "/opt/spark/work/checkpoints/velib"
)
TOPIC = "velib-stations"
PROCESSING_INTERVAL = "30 seconds"

BIKE_TYPE_SCHEMA = StructType(
    [
        StructField("mechanical", IntegerType(), True),
        StructField("ebike", IntegerType(), True),
    ]
)

STATION_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), False),
        StructField("num_bikes_available", IntegerType(), True),
        StructField("num_docks_available", IntegerType(), True),
        StructField("num_bikes_available_types", ArrayType(BIKE_TYPE_SCHEMA), True),
        StructField("is_installed", IntegerType(), True),
        StructField("is_renting", IntegerType(), True),
        StructField("is_returning", IntegerType(), True),
        StructField("last_reported", LongType(), True),
        StructField("collected_at", StringType(), True),
        StructField("name", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("capacity", IntegerType(), True),
    ]
)


def write_batch_to_mongo(batch_df, batch_id, collection):
    if batch_df.isEmpty():
        return

    (
        batch_df.write.format("mongodb")
        .mode("append")
        .option("database", DATABASE)
        .option("collection", collection)
        .option("connection.uri", MONGO_URI)
        .save()
    )
    print(f"Batch {batch_id} écrit dans MongoDB ({collection})")


def main():
    os.makedirs(CHECKPOINT_ROOT, exist_ok=True)
    spark = (
        SparkSession.builder.appName("velib-real-time-analytics")
        .master(SPARK_MASTER)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,"
            "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    stations = (
        raw.select(
            F.from_json(F.col("value").cast("string"), STATION_SCHEMA).alias("data")
        )
        .select("data.*")
        .withColumn("collected_at", F.to_timestamp("collected_at"))
        .filter(F.col("station_id").isNotNull() & F.col("collected_at").isNotNull())
        .withColumn(
            "availability_status",
            F.when(
                F.col("num_bikes_available").isNull()
                & F.col("num_docks_available").isNull(),
                "unknown",
            )
            .when(F.col("num_bikes_available") <= 0, "empty")
            .when(F.col("num_docks_available") <= 0, "full")
            .when(
                (F.col("capacity") > 0)
                & (
                    F.col("num_bikes_available") / F.col("capacity")
                    >= F.lit(0.9)
                ),
                "near_full",
            )
            .when(F.col("num_bikes_available") <= 2, "low_bikes")
            .otherwise("available"),
        )
    )

    snapshots = (
        stations.writeStream.outputMode("append")
        .foreachBatch(
            lambda batch_df, batch_id: write_batch_to_mongo(
                batch_df, batch_id, SNAPSHOTS_COLLECTION
            )
        )
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/snapshots")
        .trigger(processingTime=PROCESSING_INTERVAL)
        .start()
    )

    metrics = (
        stations.withWatermark("collected_at", "2 minutes")
        .groupBy(F.window("collected_at", "5 minutes"))
        .agg(
            F.count("*").alias("station_observations"),
            F.sum("num_bikes_available").alias("total_bikes_available"),
            F.sum("num_docks_available").alias("total_docks_available"),
            F.sum(
                F.when(F.col("num_bikes_available") <= 0, 1).otherwise(0)
            ).alias("empty_station_observations"),
            F.sum(
                F.when(F.col("num_docks_available") <= 0, 1).otherwise(0)
            ).alias("full_station_observations"),
            F.sum(
                F.when(F.col("availability_status") == "near_full", 1).otherwise(0)
            ).alias("near_full_station_observations"),
            F.sum(
                F.when(F.col("is_installed") == 1, 1).otherwise(0)
            ).alias("installed_station_observations"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "station_observations",
            "total_bikes_available",
            "total_docks_available",
            "empty_station_observations",
            "full_station_observations",
            "near_full_station_observations",
            "installed_station_observations",
        )
    )

    aggregates = (
        metrics.writeStream.outputMode("append")
        .foreachBatch(
            lambda batch_df, batch_id: write_batch_to_mongo(
                batch_df, batch_id, METRICS_COLLECTION
            )
        )
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/availability-5m")
        .trigger(processingTime=PROCESSING_INTERVAL)
        .start()
    )

    print(
        f"Streaming actif : topic={TOPIC}, MongoDB={DATABASE}, "
        f"checkpoints={CHECKPOINT_ROOT}"
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
