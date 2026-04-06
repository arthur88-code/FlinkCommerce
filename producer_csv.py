import pandas as pd
from kafka import KafkaProducer
import json
import time
from datetime import datetime

# Cấu hình
KAFKA_TOPIC = "ecommerce_events"
BOOTSTRAP_SERVERS = "localhost:9092"
CSV_FILE = "data.csv"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🚀 Bắt đầu đẩy dữ liệu từ data.csv vào Kafka...")

try:
    # Đọc file csv (thêm encoding để tránh lỗi ký tự)
    df = pd.read_csv(CSV_FILE, encoding='utf-8')
    print(f"✅ Đọc thành công {len(df)} dòng từ data.csv")

    for index, row in df.iterrows():
        message = {
            "event_time": row["event_time"],
            "event_type": row["event_type"],
            "product_id": int(row["product_id"]),
            "category_id": str(row.get("category_id", "")),
            "category_code": row.get("category_code", ""),
            "brand": row.get("brand", ""),
            "price": float(row["price"]),
            "user_id": str(row["user_id"]),
            "user_session": row.get("user_session", ""),
            "ingest_time": datetime.now().isoformat()
        }

        producer.send(KAFKA_TOPIC, value=message)

        # In tiến độ mỗi 100 dòng
        if index % 100 == 0 and index > 0:
            print(f"📤 Đã gửi {index} events vào Kafka...")

        time.sleep(0.03)   # delay nhỏ để giống real-time (có thể chỉnh)

    print(f"\n🎉 Hoàn thành! Đã đẩy tổng cộng {len(df)} events vào topic '{KAFKA_TOPIC}'")

except Exception as e:
    print(f"❌ Lỗi khi đọc/push dữ liệu: {e}")

finally:
    producer.flush()
    producer.close()