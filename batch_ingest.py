from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

def main():
    spark = SparkSession.builder \
        .appName("BatchIngest") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try:
        schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("product", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("price", DoubleType(), True),
        ])

        # Read CSV
        df = spark.read.csv("data/orders.csv", header=True, schema=schema)

        # Transformation
        df = df.dropna(subset=["quantity", "price"])
        df = df.withColumn("total_amount", col("quantity") * col("price"))

        # Write to PostgreSQL
        df.write.format("jdbc") \
            .option("url", "jdbc:postgresql://localhost/yourdatabase") \
            .option("yourdatabase", "fact_sales") \
            .option("user", "secret_user") \
            .option("password", "secret_password") \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()

        print("Batch Ingestion completed successfully")

    except Exception as e:
        print(f"X Error during batch ingestion: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
