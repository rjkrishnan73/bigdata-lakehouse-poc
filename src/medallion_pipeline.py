from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("LakehousePOC")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.4.1,software.amazon.awssdk:bundle:2.29.52",
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )


def run_pipeline():
    spark = create_spark_session()

    # 1. Generate 500,000 synthetic e-commerce orders (Raw Source)
    raw_df = (
        spark.range(1, 500001)
        .withColumnRenamed("id", "order_id")
        .withColumn(
            "city",
            F.element_at(
                F.array(F.lit("Bengaluru"), F.lit("Mumbai"), F.lit("Delhi"), F.lit("Chennai")),
                (F.col("order_id") % 4 + 1).cast("int"),
            ),
        )
        .withColumn("amount", F.round(F.rand(seed=42) * 5000 + 100, 2))
    )

    # 2. Write Bronze Layer (Raw Parquet)
    bronze_path = "s3a://lakehouse/bronze/orders/"
    raw_df.write.mode("overwrite").parquet(bronze_path)
    print("Bronze layer written to MinIO!")

    # 3. Transform & Partition into Silver Layer
    silver_df = (
        spark.read.parquet(bronze_path)
        .filter(F.col("amount") >= 500)
        .withColumn(
            "order_tier",
            F.when(F.col("amount") >= 3500, "Platinum")
            .when(F.col("amount") >= 2000, "Gold")
            .otherwise("Standard"),
        )
        .withColumn("processed_ts", F.current_timestamp())
    )

    silver_path = "s3a://lakehouse/silver/orders_clean/"
    silver_df.write.mode("overwrite").partitionBy("city").parquet(silver_path)
    print("Silver layer written to MinIO!")

    # 4. Aggregate into Gold Layer (Business KPIs)
    gold_df = (
        spark.read.parquet(silver_path)
        .groupBy("city", "order_tier")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
        )
        .orderBy("city", F.desc("total_revenue"))
    )

    gold_path = "s3a://lakehouse/gold/city_tier_revenue/"
    gold_df.write.mode("overwrite").parquet(gold_path)

    # 5. Display Gold Results
    spark.read.parquet(gold_path).show(20)
    spark.stop()


if __name__ == "__main__":
    run_pipeline()
