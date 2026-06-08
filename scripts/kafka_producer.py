import pandas as pd
from kafka import KafkaProducer
import json
import time
import os

# إعدادات كافكا
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "fraud_transactions")
KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

print("="*60)
print("🚀 REAL-TIME FRAUD PRODUCER STARTED")
print("="*60)

# تعريف الـ Producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# مسار ملف البيانات (تأكد إنه جوه فولدر scripts أو data المربوط بالـ container)
# بما إنك رابط ./data:/mnt/data فالمسار هيكون كالتالي:
FILE_PATH = os.getenv("TRANSACTIONS_FILE", "/mnt/data/input data/synthetic_fraud_dataset.csv")

def stream_data():
    try:
        # قراءة الملف
        df = pd.read_csv(FILE_PATH)
        print(f"📂 Loaded {len(df)} transactions. Starting stream...")

        for index, row in df.iterrows():
            # تحويل السطر لـ dictionary (JSON)
            message = row.to_dict()
            
            # إرسال البيانات
            producer.send(TOPIC_NAME, value=message)
            
            print(f"✅ Sent Transaction: {message['Transaction_ID']} | Amount: {message['Transaction_Amount']} | Score: {message['Risk_Score']}")
            
            # سرعة الإرسال (ممكن تخليها 0.5 لو عايز سرعة أكبر)
            time.sleep(0.01) 

    except FileNotFoundError:
        print(f"❌ Error: File not found at {FILE_PATH}")
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    stream_data()
    producer.flush()
    producer.close()
