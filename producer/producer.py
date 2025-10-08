from confluent_kafka import Producer
import uuid
import json
producer_config = {
        # 'bootstrap.servers': '172.24.64.252:9092',
        'bootstrap.servers': 'localhost:9094',
}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered {msg.value().decode('utf-8')}")
        print(f"Delivered to topic: {msg.topic()}: partition {msg.partition()} at offset {msg.offset()}")


ordered_data = {
    'order_id': str(uuid.uuid4()),
    'user': "user_123",
    'item': "crunchy-finger",
    'quantity': 10
}

values = json.dumps(ordered_data).encode('utf-8')

producer.produce(
    topic='orders',
    value=values,
    callback=delivery_report
    )

producer.flush()