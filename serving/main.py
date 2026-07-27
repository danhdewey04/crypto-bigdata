from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from .database import get_keydb_client, get_influx_client, get_trino_connection, INFLUX_BUCKET

app = FastAPI(title="Crypto Data Lakehouse API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], # Trong thực tế nên để domain cụ thể của Frontend
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
def read_root():
    return {"message": "Welcome to Crypto Serving Layer"}

# API 1: Lấy giá Realtime siêu tốc từ KeyDB
@app.get("/api/v1/klines/realtime/{symbol}")
def get_realtime_price(symbol: str):
    r = get_keydb_client()
    key = f"realtime_view:latest:{symbol.upper()}"
    # Vì dữ liệu lưu bằng hset (Hash), ta phải dùng hget để lấy field 'close'
    price = r.hget(key, "close")
    
    if not price:
        raise HTTPException(status_code=404, detail="Symbol not found in cache")
    return {"symbol": symbol.upper(), "current_price": float(price)}

# API 2: Lấy dữ liệu 24h qua từ InfluxDB để vẽ chart ngắn hạn
@app.get("/api/v1/klines/recent/{symbol}")
def get_recent_klines(symbol: str):
    client = get_influx_client()
    query_api = client.query_api()
    
    symbol_upper = symbol.upper()
    # Truy vấn Flux SQL lấy giá close trong 24h qua
    query = f'''
        from(bucket: "{INFLUX_BUCKET}")
        |> range(start: -24h)
        |> filter(fn: (r) => r["_measurement"] == "market_ticks")
        |> filter(fn: (r) => r["symbol"] == "{symbol_upper}")
        |> filter(fn: (r) => r["_field"] == "close")
        |> aggregateWindow(every: 1m, fn: last, createEmpty: false)
    '''
    tables = query_api.query(query)
    
    results = []
    for table in tables:
        for record in table.records:
            results.append({
                "time": record.get_time(),
                "close_price": record.get_value()
            })
    return {"symbol": symbol, "data": results}

# API 3: Truy vấn sức mạnh phân tán của Trino trên Iceberg cho dữ liệu dài hạn
@app.get("/api/v1/klines/history/{symbol}")
def get_historical_klines(symbol: str, limit: int = 10):
    conn = get_trino_connection()
    cursor = conn.cursor()
    
    # Truy vấn bảng view 1 giờ mà bạn vừa test thành công
    query = f"""
        SELECT start_time, open, high, low, close 
        FROM local.db.hourly_batch_view 
        -- Trong thực tế bạn có thể thêm: WHERE symbol = '{symbol}' nếu dữ liệu có trường này
        ORDER BY start_time DESC 
        LIMIT {limit}
    """
    cursor.execute(query)
    rows = cursor.fetchall()
    
    results = []
    for row in rows:
        results.append({
            "start_time": row[0],
            "open": row[1],
            "high": row[2],
            "low": row[3],
            "close": row[4]
        })
    return {"symbol": symbol, "data": results}