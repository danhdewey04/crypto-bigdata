from kafka import KafkaConsumer, TopicPartition
import time
import json

consumer = KafkaConsumer(
    bootstrap_servers=['127.0.0.1:9092'],
    api_version=(3, 7, 0),
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Đang lắng nghe dữ liệu từ toàn bộ Topic...")

tp = TopicPartition('crypto-kline', 0)
consumer.assign([tp])

print("Đã cắm cờ vào đầu Partition. Đang chờ dữ liệu...\n")

try:
    for msg in consumer:
        data = msg.value 
        binance_time = data['timestamp'] / 1000.0
        current_time = time.time()
        latency = current_time - binance_time
        print(f"[{data['symbol']}] Giá: {data['close']} | Độ trễ: {latency:.4f} giây")

except KeyboardInterrupt:
    print("\n🛑 Đang đóng Consumer...")
finally:
    consumer.close()