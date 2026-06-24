from pyspark.sql import SparkSession
from pyspark.sql.functions import window, max, min, first, last, sum, col

packages = [
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
    "org.apache.hadoop:hadoop-aws:3.3.4"
]

# Khởi tạo Spark với cấu hình Iceberg & MinIO
spark = SparkSession.builder \
    .appName("BatchLayer_Aggregate_Iceberg") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.executor.extraJavaOptions", "-Djava.net.preferIPv4Stack=true") \
    .config("spark.jars.packages", ",".join(packages)) \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "s3a://crypto-lakehouse/iceberg-data") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://127.0.0.1:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "abcd@1234") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

def run_batch_job():
    print("Bắt đầu xử lý Lô: Tổng hợp nến 1 giờ...")
    
    # 1. Đọc dữ liệu Master (dữ liệu nến đã đóng được lưu ở local.db.klines)
    try:
        raw_df = spark.read.format("iceberg").load("local.db.klines")
    except Exception as e:
        print(f"Lỗi khi đọc dữ liệu thô: {e}")
        return

    # Chuyển đổi timestamp (millisecond) sang TimestampType của Spark
    df_with_time = raw_df.withColumn("parsed_time", (col("timestamp") / 1000).cast("timestamp"))

    # 2. Xử lý Lô: Gom nhóm theo Symbol và Cửa sổ thời gian 1 giờ [cite: 96, 201]
    batch_view_df = df_with_time.groupBy(
        col("symbol"),
        window(col("parsed_time"), "1 hour")
    ).agg(
        first("open").alias("open"),
        max("high").alias("high"),
        min("low").alias("low"),
        last("close").alias("close"),
        sum("volume").alias("total_volume") # Cộng dồn tổng volume [cite: 202]
    ).select(
        "symbol", 
        col("window.start").alias("start_time"), 
        "open", "high", "low", "close", "total_volume"
    )

    # 3. Ghi vào Batch View
    try:
        # Sử dụng writeTo thay vì save để Iceberg nhận diện catalog 'local'
        batch_view_df.writeTo("local.db.hourly_batch_view").createOrReplace()
        print("Đã ghi xong Batch View!")
    except Exception as e:
        print(f"Lỗi khi ghi Batch View: {e}")
        
if __name__ == "__main__":
    run_batch_job()