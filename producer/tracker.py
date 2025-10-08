from confluent_kafka import Consumer
import json

consumer_config = {
    # 'bootstrap.servers': '172.24.64.252:9092',
    'bootstrap.servers': 'localhost:9094',
    'group.id': 'order-tracker',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)

consumer.subscribe(['orders'])

print(f" Consumer started. Listening to 'orders' topic...")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        value = msg.value().decode('utf-8')
        order = json.loads(value)

        print(f"Received order: {order['quantity']} x {order['item']} for {order['user']} (order_id: {order['order_id']})")

except KeyboardInterrupt:
    print(f'Stopping consumer...')

finally:
    consumer.close()
