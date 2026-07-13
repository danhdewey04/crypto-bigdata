from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
import redis

# Cấu hình Kafka và KeyDB (Redis-compatible)
KAFKA_BROKER = "127.0.0.1:9092"
KEYDB_HOST = "127.0.0.1"
KEYDB_PORT = 6380
INFLUX_URL = "http://127.0.0.1:8086"
INFLUX_TOKEN = "BtkIFnzTWQyi1OFrpNgZDLY7N-16cBz_bay-CJkQVLXTD8pN2Qr5moT_KbkKf8Cf9IpGJqFjUEXL0RJzj6X1Xw=="
INFLUX_ORG = "c647b8bd14e6ae32"
INFLUX_BUCKET = "crypto_bucket" 

# 1. Cấu hình Spark gộp chung Kafka, Iceberg, Postgres và MinIO
spark = SparkSession.builder \
    .appName("StreamingLayer_Kafka_To_Lakehouse") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "jdbc") \
    .config("spark.sql.catalog.local.uri", "jdbc:postgresql://127.0.0.1:5432/iceberg_db") \
    .config("spark.sql.catalog.local.jdbc.user", "admin") \
    .config("spark.sql.catalog.local.jdbc.password", "password") \
    .config("spark.sql.catalog.local.jdbc.schema-version", "V1") \
    .config("spark.sql.catalog.local.warehouse", "s3a://crypto-lakehouse/iceberg-data") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://127.0.0.1:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "abcd@1234") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Khởi tạo Database và Bảng Iceberg ngay lập tức để Batch Layer không bị lỗi NotFound
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db")
spark.sql("""
    CREATE TABLE IF NOT EXISTS local.db.klines (
        symbol STRING,
        timestamp LONG,
        open DOUBLE,
        high DOUBLE,
        low DOUBLE,
        close DOUBLE,
        volume DOUBLE,
        is_closed BOOLEAN
    ) USING iceberg
""")

schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", DoubleType(), True),
    StructField("is_closed", BooleanType(), True)
])

def write_realtime_view(df, epoch_id):
    """Cập nhật dữ liệu nóng vào KeyDB (Real-time View) và InfluxDB"""
    records = df.collect()
    if not records:
        return

    # Kết nối tới KeyDB bằng thư viện redis
    r_cache = redis.Redis(host=KEYDB_HOST, port=KEYDB_PORT, decode_responses=True)
    
    for row in records:
        symbol = row['symbol']
        r_cache.hset(f"realtime_view:latest:{symbol}", mapping={
            "timestamp": row['timestamp'],
            "close": row['close'],
            "volume": row['volume']
        })
        r_cache.expire(f"realtime_view:latest:{symbol}", 300) 

    # Ghi dữ liệu vào InfluxDB
    with InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG) as client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        for row in records:
            point = Point("market_ticks") \
                .tag("symbol", row['symbol']) \
                .field("close", row['close']) \
                .field("volume", row['volume']) \
                .time(row['timestamp'], WritePrecision.MS)
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

# 3. Đọc dữ liệu từ Kafka
raw_stream = spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKER).option("subscribe", "crypto-kline").load()
parsed_stream = raw_stream.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*")

# 4. Khởi chạy luồng 1: Ghi vào KeyDB & InfluxDB (Speed Layer)
query_speed = parsed_stream.writeStream \
    .outputMode("update") \
    .foreachBatch(write_realtime_view) \
    .start()

# 5. Khởi chạy luồng 2: Ghi song song vào Lakehouse (Iceberg/MinIO) để Batch Layer sử dụng
query_lakehouse = parsed_stream.writeStream \
    .format("iceberg") \
    .outputMode("append") \
    .trigger(processingTime="30 seconds") \
    .option("path", "local.db.klines") \
    .option("checkpointLocation", "/tmp/spark-checkpoints/iceberg_klines") \
    .start()

print("🚀 Đang ghi dữ liệu song song vào: KeyDB, InfluxDB và Iceberg (MinIO)...")
spark.streams.awaitAnyTermination()