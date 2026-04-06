from kafka import KafkaConsumer
from elasticsearch import Elasticsearch, helpers
import psycopg2
import json
from datetime import datetime
import math

# ====================== CONFIG ======================
KAFKA_TOPIC = "ecommerce_events"
BOOTSTRAP_SERVERS = "localhost:9092"

# Elasticsearch
ES_HOST = "http://localhost:9200"
ES_INDEX = "ecommerce_events"

# PostgreSQL
PG_HOST = "localhost"
PG_DB = "postgres"
PG_USER = "postgres"
PG_PASSWORD = "postgres"
PG_PORT = "5432"

# ====================== CONNECT ELASTICSEARCH ======================
es = Elasticsearch([ES_HOST], verify_certs=False)

if not es.ping():
    print("❌ Không kết nối được Elasticsearch!")
    exit()
else:
    print("✅ Đã kết nối Elasticsearch")

# ====================== CONNECT POSTGRES ======================
conn = psycopg2.connect(
    host=PG_HOST,
    database=PG_DB,
    user=PG_USER,
    password=PG_PASSWORD,
    port=PG_PORT
)

cursor = conn.cursor()
print("✅ Đã kết nối PostgreSQL")

# ====================== CREATE TABLE ======================
cursor.execute("""
CREATE TABLE IF NOT EXISTS ecommerce_events (
    event_time TIMESTAMP,
    event_type TEXT,
    product_id TEXT,
    category_id TEXT,
    category_code TEXT,
    brand TEXT,
    price FLOAT,
    user_id TEXT,
    user_session TEXT
)
""")
conn.commit()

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

        # ===== TIMESTAMP (cho Elasticsearch) =====
        try:
            if 'event_time' in event and event['event_time']:
                clean_time = event['event_time'].replace(" UTC", "")
                dt = datetime.strptime(clean_time, "%Y-%m-%d %H:%M:%S")
                event['@timestamp'] = dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            else:
                event['@timestamp'] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        except:
            event['@timestamp'] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        # ================= ELASTICSEARCH =================
        actions.append({
            "_index": ES_INDEX,
            "_source": event
        })

        # ================= POSTGRESQL =================
        try:
            cursor.execute("""
                INSERT INTO ecommerce_events (
                    event_time, event_type, product_id, category_id,
                    category_code, brand, price, user_id, user_session
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                event.get("event_time"),
                event.get("event_type"),
                event.get("product_id"),
                event.get("category_id"),
                event.get("category_code"),
                event.get("brand"),
                event.get("price"),
                event.get("user_id"),
                event.get("user_session")
            ))
        except Exception as e:
            print("⚠️ PostgreSQL insert lỗi:", e)

        # ================= BULK =================
        if len(actions) >= 100:
            try:
                helpers.bulk(es, actions)
                conn.commit()  # commit PostgreSQL
                print(f"✅ Đã ghi {len(actions)} records")
            except Exception as e:
                print("⚠️ Bulk error:", e)

            actions = []

        # ================= LOG =================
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
            conn.commit()
            print(f"✅ Đã ghi {len(actions)} records cuối")
        except Exception as e:
            print("⚠️ Lỗi khi ghi cuối:", e)

    cursor.close()
    conn.close()
    print("👋 Consumer dừng hoàn toàn.")