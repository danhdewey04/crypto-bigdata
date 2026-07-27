import redis
from influxdb_client import InfluxDBClient
from trino.dbapi import connect

# 1. Cấu hình KeyDB (Cache)
def get_keydb_client():
    return redis.Redis(host='localhost', port=6380, db=0, decode_responses=True)

# 2. Cấu hình InfluxDB (Time-series)
INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "tCH47K_IJ_v3mfkIVsgqPqbME2nckixbklz-xwn3m4BpdVGLoB_fVqQ5Hj4BwtLIQyf9ryDoN1XluSAoQr5RkA=="
INFLUX_ORG = "2ac10f61e3fcece7"
INFLUX_BUCKET = "crypto_bucket"

def get_influx_client():
    return InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)

# 3. Cấu hình Trino (Data Lake / Iceberg)
def get_trino_connection():
    return connect(
        host="localhost",
        port=8080,
        user="trino-user",
        catalog="local", # Catalog kết nối qua Postgres của bạn
        schema="db"
    )