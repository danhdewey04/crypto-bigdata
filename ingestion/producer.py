import asyncio
import json
import websockets
from kafka import KafkaProducer 
import time

# --- CẤU HÌNH KAFKA ---
KAFKA_BROKER = '127.0.0.1:9092'
KAFKA_TOPIC = 'crypto-kline'

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    api_version=(3, 7, 0),
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8'), 
)

async def fetch_binance_data():
    url = "wss://stream.binance.com:9443/ws/btcusdt@kline_1s"
    
    while True:
        try:
            print(f"🔄 Đang kết nối tới Binance: {url}...")
            async with websockets.connect(url) as ws:
                print("✅ Kết nối thành công!")
                
                while True:
                    data = await ws.recv()
                    msg = json.loads(data)
                    kline = msg['k']
                    
                    payload = {
                        "symbol": kline['s'],
                        "timestamp": kline['t'],
                        "open": float(kline['o']),
                        "high": float(kline['h']),
                        "low": float(kline['l']),
                        "close": float(kline['c']),
                        "volume": float(kline['v']),
                        "is_closed": kline['x']
                    }
                    
                    producer.send(
                        topic=KAFKA_TOPIC, 
                        key=payload['symbol'], 
                        value=payload
                    )
                    print(f" [{payload['symbol']}] Đã đẩy vào Kafka. Giá: {payload['close']}")

        except Exception as e:
            print(f"❌ Lỗi: {e}. Thử lại sau 3 giây...")
            await asyncio.sleep(3)

if __name__ == "__main__":
    try:
        asyncio.run(fetch_binance_data())
    except KeyboardInterrupt:
        print("\n Đang đóng Producer...")
        producer.close()