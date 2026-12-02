import argparse
import os
import shutil

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from src.common.spark import DATA, GOLD, get_spark

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
CHECKPOINTS = DATA / "tmp" / "checkpoints" / "live"
STAGING = DATA / "tmp" / "live_staging"

SCHEMA = StructType([
    StructField("event_ts", StringType()),
    StructField("event_type", StringType()),
    StructField("product_id", LongType()),
    StructField("category_l1", StringType()),
    StructField("brand", StringType()),
    StructField("price", DoubleType()),
    StructField("user_id", LongType()),
    StructField("session_id", StringType()),
])


def is_type(t: str):
    return (F.col("event_type") == t).cast("int")


def revenue():
    return F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2)


def snapshot_writer(name: str, order_by):
    target = GOLD / name

    def write(batch_df, batch_id):
        pdf = batch_df.orderBy(*order_by).toPandas()
        STAGING.mkdir(parents=True, exist_ok=True)
        target.mkdir(parents=True, exist_ok=True)
        tmp = STAGING / f"{name}.parquet"
        pdf.to_parquet(tmp, index=False)
        os.replace(tmp, target / "part-0.parquet")
        if name == "live_kpi" and len(pdf):
            last = pdf.iloc[-1]
            print(f"batch {batch_id}: {len(pdf)} minutes, last {last['window_start']} "
                  f"events={last['n_events']} purchases={last['n_purchases']}", flush=True)

    return write


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="events")
    parser.add_argument("--window", default="1 minute")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--starting-offsets", default="latest")
    args = parser.parse_args()

    shutil.rmtree(CHECKPOINTS, ignore_errors=True)
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--packages {KAFKA_PACKAGE} --conf spark.jars.ivy={DATA / 'tmp' / 'ivy'} pyspark-shell"
    )

    spark = get_spark("stream_job")
    spark.sparkContext.setLogLevel("ERROR")

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .where(F.col("event_ts").isNotNull())
    )

    window = F.window("event_ts", args.window)

    live_kpi = (
        events.groupBy(window)
        .agg(
            F.count("*").alias("n_events"),
            F.sum(is_type("view")).alias("n_views"),
            F.sum(is_type("cart")).alias("n_carts"),
            F.sum(is_type("purchase")).alias("n_purchases"),
            revenue().alias("revenue"),
            F.approx_count_distinct("user_id").alias("active_users"),
            F.approx_count_distinct("session_id").alias("active_sessions"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "n_events", "n_views", "n_carts", "n_purchases", "revenue",
            "active_users", "active_sessions",
        )
    )

    live_top_products = (
        events.where(F.col("event_type") == "purchase")
        .groupBy(window, "product_id", "category_l1", "brand")
        .agg(F.count("*").alias("n_purchases"), F.round(F.sum("price"), 2).alias("revenue"))
        .select(
            F.col("window.start").alias("window_start"),
            "product_id", "category_l1", "brand", "n_purchases", "revenue",
        )
    )

    queries = []
    for name, df, order_by in [
        ("live_kpi", live_kpi, ["window_start"]),
        ("live_top_products", live_top_products, ["window_start", F.desc("revenue")]),
    ]:
        queries.append(
            df.writeStream.outputMode("complete")
            .foreachBatch(snapshot_writer(name, order_by))
            .option("checkpointLocation", str(CHECKPOINTS / name))
            .trigger(processingTime=args.trigger)
            .queryName(name)
            .start()
        )

    print(f"Streaming started: {args.topic} -> {GOLD / 'live_kpi'}, {GOLD / 'live_top_products'}", flush=True)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopped")
    finally:
        for q in queries:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
