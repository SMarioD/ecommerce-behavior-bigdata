import argparse
import time

from pyspark.sql import functions as F

from src.analysis.paths import resolve, write_small
from src.common.spark import get_spark

PRICE_BANDS = [(0, 50), (50, 100), (100, 250), (250, 500), (500, 1000), (1000, None)]


def price_band(col):
    expr = None
    for lo, hi in PRICE_BANDS:
        label = f"{lo}+" if hi is None else f"{lo}-{hi}"
        cond = col >= lo if hi is None else (col >= lo) & (col < hi)
        expr = F.when(cond, label) if expr is None else expr.when(cond, label)
    return expr


def flag(t: str):
    return F.max((F.col("event_type") == t).cast("int"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sample", action="store_true", help="folosește eșantionul de o zi")
    args = parser.parse_args()

    spark = get_spark("funnel")
    spark.sparkContext.setLogLevel("ERROR")
    start = time.time()
    ev_path, ses_path, out = resolve(args.sample)

    sessions = spark.read.parquet(str(ses_path)).where(~F.col("is_outlier"))
    events = (
        spark.read.parquet(str(ev_path))
        .join(sessions.select("session_id"), "session_id", "left_semi")
        .withColumn("price_band", price_band(F.col("price")))
        .cache()
    )

    per_cat = events.groupBy("event_date", "category_l1", "session_id").agg(
        flag("view").alias("v"), flag("cart").alias("c"), flag("purchase").alias("p"),
    )
    funnel_category = (
        per_cat.groupBy("event_date", "category_l1").agg(
            F.sum("v").alias("sessions_view"),
            F.sum(F.greatest("c", "p")).alias("sessions_cart"),
            F.sum("p").alias("sessions_purchase"),
        )
        .withColumn("view_to_cart",
                    F.round(F.col("sessions_cart") / F.greatest(F.col("sessions_view"), F.lit(1)), 4))
        .withColumn("cart_to_purchase",
                    F.round(F.col("sessions_purchase") / F.greatest(F.col("sessions_cart"), F.lit(1)), 4))
        .orderBy("event_date", F.desc("sessions_view"))
    )

    funnel_hourly = (
        sessions.groupBy(
            F.dayofweek("session_start").alias("weekday"),  # 1 = duminică ... 7 = sâmbătă
            F.hour("session_start").alias("hour"),
        ).agg(
            F.count("*").alias("n_sessions"),
            F.sum(F.col("reached_cart").cast("int")).alias("sessions_cart"),
            F.sum(F.col("has_purchase").cast("int")).alias("sessions_purchase"),
            F.round(F.sum("revenue"), 2).alias("revenue"),
        )
        .withColumn("cart_rate", F.round(F.col("sessions_cart") / F.col("n_sessions"), 4))
        .withColumn("conversion_rate", F.round(F.col("sessions_purchase") / F.col("n_sessions"), 4))
        .orderBy("weekday", "hour")
    )

    is_cart = F.col("event_type") == "cart"
    carted = (
        events.where(F.col("event_type").isin("cart", "purchase"))
        .groupBy("session_id", "product_id").agg(
            flag("cart").alias("c"), flag("purchase").alias("p"),
            *[F.first(F.when(is_cart, F.col(d)), ignorenulls=True).alias(d)
              for d in ("category_l1", "brand", "price_band")],
        )
        .where("c = 1")
        .cache()
    )

    def abandonment(dim: str):
        return carted.groupBy(F.lit(dim).alias("dimension"), F.col(dim).cast("string").alias("value")).agg(
            F.countDistinct("session_id").alias("sessions_cart"),
            F.countDistinct(F.when(F.col("p") == 1, F.col("session_id"))).alias("sessions_purchase"),
        )

    cart_abandonment = (
        abandonment("category_l1")
        .unionByName(abandonment("brand"))
        .unionByName(abandonment("price_band"))
        .withColumn("sessions_abandoned", F.col("sessions_cart") - F.col("sessions_purchase"))
        .withColumn("abandon_rate", F.round(F.col("sessions_abandoned") / F.col("sessions_cart"), 4))
        .orderBy("dimension", F.desc("sessions_cart"))
    )

    print(f"\nScriu în {out}")
    for name, df in [("funnel_category", funnel_category), ("funnel_hourly", funnel_hourly),
                     ("cart_abandonment", cart_abandonment)]:
        print(f"  {name:<18}{write_small(df, out / name):>8,} rânduri")

    check = spark.read.parquet(str(out / "funnel_hourly")).agg(
        F.sum("n_sessions"), F.sum("sessions_cart"), F.sum("sessions_purchase")).first()
    ref = sessions.agg(F.count("*"), F.sum(F.col("reached_cart").cast("int")),
                       F.sum(F.col("has_purchase").cast("int"))).first()
    print(f"Verificare sesiuni / coș / cumpărare: {tuple(check)} vs silver {tuple(ref)}"
          f" -> {'OK' if tuple(check) == tuple(ref) else 'DIFERENȚĂ'}")
    print(f"Gata în {time.time() - start:.0f}s")
    spark.stop()


if __name__ == "__main__":
    main()
