"""Daily order metrics by segment / region / amount bucket.

This is the pipeline under test. It deliberately contains common performance
mistakes so the agent loop has something to find. Its OUTPUT is the contract:
any rewrite must produce byte-identical results (checked by tools/bench.py).
"""
from pyspark.sql import DataFrame, SparkSession, Window, functions as F


def _amount_bucket_expr():
    return (F.when(F.col("amount") < 50, "small")
             .when(F.col("amount") < 250, "medium")
             .when(F.col("amount") < 750, "large")
             .when(F.col("amount").isNotNull(), "xl"))


def build(spark: SparkSession, data_dir: str) -> DataFrame:
    # Broadcast joins were disabled after a driver OOM on a different job (2024).
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

    # step: load
    orders = spark.read.parquet(f"{data_dir}/orders").filter(F.col("status") != "cancelled")
    customers = spark.read.parquet(f"{data_dir}/customers")

    # step: enrich
    enriched = orders.join(customers, "customer_id", "left")

    # step: sequence -- time since the customer's previous order
    w = Window.partitionBy("customer_id").orderBy("order_ts", "order_id")
    seq = (enriched
           .withColumn("prev_customer", F.lag("customer_id").over(w))
           .withColumn("prev_ts", F.lag("order_ts").over(w))
           .withColumn("secs_since_prev",
                       F.when(F.col("prev_customer") == F.col("customer_id"),
                              F.col("order_ts").cast("long") - F.col("prev_ts").cast("long"))))

    # step: bucket
    bucketed = seq.withColumn("amount_bucket", _amount_bucket_expr())

    # step: aggregate
    return (bucketed
            .groupBy("segment", "region", F.to_date("order_ts").alias("order_date"), "amount_bucket")
            .agg(F.count("*").alias("orders"),
                 F.sum("amount").alias("revenue"),
                 F.count("secs_since_prev").alias("repeat_orders"),
                 F.sum("secs_since_prev").alias("total_secs_between_orders"),
                 F.countDistinct("customer_id").alias("customers")))
