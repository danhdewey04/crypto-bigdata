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
INFLUX_URL = "127.0.0.1:8086"
INFLUX_TOKEN = "BtkIFnzTWQyi1OFrpNgZDLY7N-16cBz_bay-CJkQVLXTD8pN2Qr5moT_KbkKf8Cf9IpGJqFjUEXL0RJzj6X1Xw=="
INFLUX_ORG = "c647b8bd14e6ae32"
INFLUX_BUCKET = "crypto_bucket" 

spark = SparkSession.builder \
    .appName("SpeedLayer_Kafka_To_KeyDB") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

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
    """Cập nhật dữ liệu nóng vào KeyDB (Real-time View)"""
    records = df.collect()
    if not records:
        return

    # Kết nối tới KeyDB bằng thư viện redis
    r_cache = redis.Redis(host=KEYDB_HOST, port=KEYDB_PORT, decode_responses=True)
    
    for row in records:
        symbol = row['symbol']
        # Lưu trạng thái nến mới nhất
        r_cache.hset(f"realtime_view:latest:{symbol}", mapping={
            "timestamp": row['timestamp'],
            "close": row['close'],
            "volume": row['volume']
        })
        # Giữ dữ liệu nóng trong 5 phút (chờ Batch Layer gom lại)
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
# Đọc Stream và đẩy vào KeyDB
raw_stream = spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKER).option("subscribe", "crypto-kline").load()
parsed_stream = raw_stream.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*")

query = parsed_stream.writeStream.outputMode("update").foreachBatch(write_realtime_view).start()
query.awaitTermination()