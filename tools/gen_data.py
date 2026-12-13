"""Generate deterministic synthetic data with a realistic hot key.

orders:    ~4M rows, ~35% of them belong to customer_id 0 (a "guest checkout" style hot key)
customers: 200,001 rows (small dimension, easily broadcastable)
"""
import argparse
import os

from pyspark.sql import SparkSession, functions as F


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=4_000_000)
    ap.add_argument("--out", default="data")
    args = ap.parse_args()

    spark = (SparkSession.builder.master("local[4]").appName("gen_data")
             .config("spark.driver.memory", "4g").getOrCreate())

    n_customers = 200_000
    statuses = F.array(*[F.lit(s) for s in ["completed", "completed", "completed", "shipped", "cancelled"]])
    orders = (spark.range(args.rows).withColumnRenamed("id", "order_id")
              .withColumn("customer_id",
                          F.when(F.pmod(F.hash("order_id"), F.lit(100)) < 35, F.lit(0).cast("long"))
                          .otherwise((F.pmod(F.hash(F.col("order_id") * 7), F.lit(n_customers)) + 1).cast("long")))
              .withColumn("order_ts", F.timestamp_seconds(
                  F.lit(1767225600) + F.pmod(F.hash("order_id", F.lit(1)), F.lit(365 * 86400))))
              .withColumn("amount", (F.pmod(F.hash("order_id", F.lit(2)), F.lit(100_000)) / 100).cast("decimal(12,2)"))
              .withColumn("status", F.element_at(statuses, (F.pmod(F.hash("order_id", F.lit(3)), F.lit(5)) + 1).cast("int"))))

    segs = F.array(*[F.lit(s) for s in ["consumer", "smb", "enterprise", "education", "government"]])
    regions = F.array(*[F.lit(s) for s in ["NA", "EMEA", "APAC", "LATAM"]])
    customers = (spark.range(0, n_customers + 1).withColumnRenamed("id", "customer_id")
                 .withColumn("segment", F.element_at(segs, (F.pmod(F.hash("customer_id"), F.lit(5)) + 1).cast("int")))
                 .withColumn("region", F.element_at(regions, (F.pmod(F.hash("customer_id", F.lit(9)), F.lit(4)) + 1).cast("int"))))

    orders.repartition(8).write.mode("overwrite").parquet(os.path.join(args.out, "orders"))
    customers.repartition(1).write.mode("overwrite").parquet(os.path.join(args.out, "customers"))
    print(f"wrote {args.rows:,} orders and {n_customers + 1:,} customers to {args.out}/")
    spark.stop()


if __name__ == "__main__":
    main()
