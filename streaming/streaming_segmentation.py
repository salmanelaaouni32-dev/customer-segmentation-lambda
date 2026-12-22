import os
import sys
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, "/workspace")

from spark_job.kmeans_scorer import assign_nearest_segment, load_centroids


EVENT_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
    ]
)


def build_spark_session(app_name: str = "LambdaStreamingSegmentation") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def compute_windowed_features(raw_kafka_df: DataFrame) -> DataFrame:
    parsed = (
        raw_kafka_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("user_id").isNotNull() & F.col("event_time").isNotNull())
        .withColumn(
            "event_ts",
            F.coalesce(
                F.to_timestamp(F.col("event_time"), "yyyy-MM-dd HH:mm:ss 'UTC'"),
                F.to_timestamp(F.col("event_time")),
            ),
        )
        .filter(F.col("event_ts").isNotNull())
        .withColumn("price_clean", F.coalesce(F.col("price"), F.lit(0.0)))
    )

    aggregated = (
        parsed.withWatermark("event_ts", "10 minutes")
        .groupBy(
            F.col("user_id"),
            F.window(F.col("event_ts"), "1 hour", "15 minutes").alias("win"),
        )
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast(IntegerType()).alias("views"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).cast(IntegerType()).alias("carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).cast(IntegerType()).alias("purchases"),
            F.sum(
                F.when(F.col("event_type") == "purchase", F.col("price_clean")).otherwise(0.0)
            )
            .cast(DoubleType())
            .alias("spend_amount"),
            F.approx_count_distinct(F.col("category_code")).cast(IntegerType()).alias("distinct_categories"),
        )
        .withColumn("window_start", F.col("win.start"))
        .withColumn("window_end", F.col("win.end"))
        .drop("win")
        .withColumn(
            "avg_basket",
            F.when(F.col("purchases") > 0, F.round(F.col("spend_amount") / F.col("purchases"), 4)).otherwise(0.0),
        )
        .withColumn(
            "view_to_purchase_ratio",
            F.when(F.col("purchases") > 0, F.round(F.col("views") / F.col("purchases"), 4))
            .otherwise(F.col("views").cast(DoubleType())),
        )
        .withColumn(
            "cart_abandon_rate",
            F.when(
                F.col("carts") > 0,
                F.round(F.greatest(F.lit(0.0), (F.col("carts") - F.col("purchases")) / F.col("carts")), 4),
            ).otherwise(0.0),
        )
    )

    return aggregated


def make_foreach_batch_handler(centroids_path: Optional[str]):
    centroids = load_centroids(centroids_path)

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return

        records: List[Dict[str, Any]] = []
        for r in rows:
            features = {
                "views": float(r["views"] or 0),
                "carts": float(r["carts"] or 0),
                "purchases": float(r["purchases"] or 0),
                "spend_amount": float(r["spend_amount"] or 0.0),
                "distinct_categories": float(r["distinct_categories"] or 0),
                "avg_basket": float(r["avg_basket"] or 0.0),
                "view_to_purchase_ratio": float(r["view_to_purchase_ratio"] or 0.0),
                "cart_abandon_rate": float(r["cart_abandon_rate"] or 0.0),
            }
            segment_id, distance = assign_nearest_segment(features, centroids)
            records.append(
                {
                    "user_id": int(r["user_id"]),
                    "segment_id": int(segment_id),
                    "centroid_distance": float(distance),
                    "window_start": r["window_start"].isoformat() if r["window_start"] else None,
                    "window_end": r["window_end"].isoformat() if r["window_end"] else None,
                    "stream_metrics": {
                        "views": int(r["views"] or 0),
                        "carts": int(r["carts"] or 0),
                        "purchases": int(r["purchases"] or 0),
                        "spend_amount": float(r["spend_amount"] or 0.0),
                        "distinct_categories": int(r["distinct_categories"] or 0),
                        "avg_basket": float(r["avg_basket"] or 0.0),
                        "view_to_purchase_ratio": float(r["view_to_purchase_ratio"] or 0.0),
                        "cart_abandon_rate": float(r["cart_abandon_rate"] or 0.0),
                    },
                }
            )

        try:
            from serving.mongo_serving import upsert_stream_profiles

            upsert_stream_profiles(records)
            print(f"[Batch {batch_id}] {len(records)} profils envoyés vers MongoDB.")
        except ImportError:
            print(f"[Batch {batch_id}] Aperçu de {len(records)} profils (mongo_serving non encore branché) :")
            for rec in records[:5]:
                print("  ->", rec)

    return process_batch


def main() -> None:
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "events")
    checkpoint_dir = os.getenv("SPARK_CHECKPOINT_DIR", "/workspace/spark_job/checkpoints/events_agg")
    centroids_path = os.getenv("CENTROIDS_PATH")

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    features_df = compute_windowed_features(kafka_stream)

    query = (
        features_df.writeStream.outputMode("update")
        .foreachBatch(make_foreach_batch_handler(centroids_path))
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()