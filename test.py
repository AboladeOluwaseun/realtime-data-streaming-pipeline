from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'users_created',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening to Kafka...")
for message in consumer:
    print(f"Received: {message.value}")
    break  # Just print one message