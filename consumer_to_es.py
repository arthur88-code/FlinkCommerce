from kafka import KafkaConsumer
from elasticsearch import Elasticsearch, helpers
import json
from datetime import datetime
import math

# ====================== CONFIG ======================
KAFKA_TOPIC = "ecommerce_events"
BOOTSTRAP_SERVERS = "localhost:9092"

ES_HOST = "http://localhost:9200"
ES_INDEX = "ecommerce_events"

# ====================== ELASTICSEARCH ======================
es = Elasticsearch([ES_HOST], verify_certs=False)

if not es.ping():
    print("❌ Không kết nối được Elasticsearch!")
    exit()
else:
    print("✅ Đã kết nối Elasticsearch")

# ====================== KAFKA ======================
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='es-consumer-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print(f"🚀 Consumer đang chạy... Topic: {KAFKA_TOPIC}")

actions = []
count = 0

# ====================== CLEAN DATA ======================
def clean_event(event):
    for key, value in event.items():
        if isinstance(value, float) and math.isnan(value):
            event[key] = None

        if key in ["product_id", "user_id", "category_id"]:
            event[key] = str(value)

    return event

# ====================== STREAM ======================
try:
    for message in consumer:
        event = message.value
        count += 1

        # ===== CLEAN =====
        event = clean_event(event)

        # ===== TIMESTAMP =====
        try:
            if 'event_time' in event and event['event_time']:
                clean_time = event['event_time'].replace(" UTC", "")
                dt = datetime.strptime(clean_time, "%Y-%m-%d %H:%M:%S")
                event['@timestamp'] = dt.isoformat() + "Z"
            else:
                event['@timestamp'] = datetime.utcnow().isoformat() + "Z"
        except:
            event['@timestamp'] = datetime.utcnow().isoformat() + "Z"

        # ===== ADD BULK =====
        actions.append({
            "_index": ES_INDEX,
            "_source": event
        })

        # ===== BULK =====
        if len(actions) >= 100:
            helpers.bulk(es, actions)
            actions = []

        # 🎯 LOG mỗi 1000 record
        if count % 1000 == 0:
            print(f"📤 Đã xử lý {count} events")

# ====================== STOP ======================
except KeyboardInterrupt:
    print("\n⛔ Dừng consumer...")

finally:
    if actions:
        print("📦 Gửi nốt dữ liệu còn lại...")
        try:
            helpers.bulk(es, actions)
            print(f"✅ Đã ghi {len(actions)} records cuối")
        except Exception as e:
            print("⚠️ Lỗi khi ghi cuối:", e)

    print("👋 Consumer dừng hoàn toàn.")