from confluent_kafka import Consumer, Producer
import os
from dotenv import load_dotenv

load_dotenv()

LOCAL_KAFKA = "kafka:9092"
LOCAL_TOPIC = "fraud_predictions"

AZURE_EVENT_HUB_NAMESPACE = os.getenv("AZURE_EVENT_HUB_NAMESPACE")
AZURE_EVENT_HUB_CONNECTION_STRING = os.getenv("AZURE_EVENT_HUB_CONNECTION_STRING")
AZURE_EVENT_HUB_TOPIC = "fraud_predictions"

consumer = Consumer({
    "bootstrap.servers": LOCAL_KAFKA,
    "group.id": "azure-bridge-consumer",
    "auto.offset.reset": "latest"
})

producer = Producer({
    "bootstrap.servers": f"{AZURE_EVENT_HUB_NAMESPACE}.servicebus.windows.net:9093",
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "$ConnectionString",
    "sasl.password": AZURE_EVENT_HUB_CONNECTION_STRING,
})

consumer.subscribe([LOCAL_TOPIC])

print("Reading from Kafka and sending to Azure Event Hubs...")

while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue

    if msg.error():
        print("Consumer error:", msg.error())
        continue

    value = msg.value()

    producer.produce(
        AZURE_EVENT_HUB_TOPIC,
        value=value
    )

    producer.flush()

    print("Sent to Azure:", value.decode("utf-8"))