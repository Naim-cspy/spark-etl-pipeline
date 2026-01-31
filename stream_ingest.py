from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

#1. Global scope

def write_to_postgres(df, batch_id):
    print(f"DEBUG: Processing Batch {batch_id}")
    df.show()

    if not df.rdd.isEmpty():
        try:
            df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://localhost:5432/yourdatabase") \
                .option("dbtable", "staging_sales") \
                .option("user", "secret_user") \
                .option("password", "secret_password") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()

            print(f"Writing batch {batch_id} with {df.count()} rows")
            df.show()
        except Exception as e:
            print(f"Error: {e}")

def main():
    # 2. Initialize Spark Session
    spark = SparkSession.builder \
        .appName("StreamIngest") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 3. Define Schema
    schema = StructType([
        StructField("event_id", IntegerType(), True),
        StructField("product", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("price", DoubleType(), True)
    ])

    # 4. Read from Socket
    raw_stream = spark.readStream \
        .format("socket") \
        .option("host", "localhost") \
        .option("port", 9999) \
        .load()

    # 5. Transform: Parse JSON and calculate total
    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    enriched_stream = parsed_stream.withColumn(
        "total_amount", col("quantity") * col("price")
    )

    # 6. Output using foreachBatch
    query = enriched_stream.writeStream \
        .foreachBatch(write_to_postgres) \
        .option("checkpointLocation", "/tmp/checkpoints/stream_ingest") \
        .outputMode("append") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
