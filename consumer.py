import time
import random
import threading
from collections import deque
from datetime import datetime
from confluent_kafka.avro import AvroConsumer, AvroProducer, load

# -----------------------------
# Config
# -----------------------------
BOOTSTRAP_SERVERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
ORDERS_TOPIC = "orders"
DLQ_TOPIC = "orders_dlq"
GROUP_ID = "order_consumer_group"
MAX_RETRIES = 3

# -----------------------------
# Load schema
# -----------------------------
value_schema = load("order.avsc")

# -----------------------------
# Consumer config
# -----------------------------
consumer_config = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "schema.registry.url": SCHEMA_REGISTRY_URL,
    "auto.offset.reset": "earliest"
}

consumer = AvroConsumer(consumer_config)
consumer.subscribe([ORDERS_TOPIC])

# -----------------------------
# DLQ Producer
# -----------------------------
producer_config = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "schema.registry.url": SCHEMA_REGISTRY_URL
}
dlq_producer = AvroProducer(producer_config, default_value_schema=value_schema)

# -----------------------------
# DLQ Consumer for monitoring
# -----------------------------
class DLQMonitor(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.consumer = AvroConsumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "dlq_monitor_group",
            "schema.registry.url": SCHEMA_REGISTRY_URL,
            "auto.offset.reset": "earliest"
        })
        self.consumer.subscribe([DLQ_TOPIC])

    def run(self):
        print("🔍 DLQ Monitor Started")
        while True:
            msg = self.consumer.poll(5.0)
            if msg is None:
                continue
            if msg.error():
                print("DLQ Error:", msg.error())
                continue
            dlq_message = msg.value()
            original_order = dlq_message.get("original_order", {})
            print(f"🚨 DLQ MESSAGE: {original_order.get('orderId')} | Reason: {dlq_message.get('error_reason')} | Failed at: {datetime.fromtimestamp(dlq_message.get('failed_at')).strftime('%Y-%m-%d %H:%M:%S')}")
        self.consumer.close()

# -----------------------------
# Running average
# -----------------------------
price_window = deque(maxlen=20)
total_orders = 0
successful_orders = 0
failed_orders = 0

# -----------------------------
# DLQ helper
# -----------------------------
def send_to_dlq(order, reason):
    dlq_message = {
        "original_order": order,
        "error_reason": reason,
        "failed_at": time.time(),
    }
    dlq_producer.produce(DLQ_TOPIC, value=dlq_message)
    dlq_producer.flush()
    print(f"📨 Sent to DLQ: {order['orderId']} - Reason: {reason}")

# -----------------------------
# Order processing with retry
# -----------------------------
def process_order(order):
    global total_orders, successful_orders, failed_orders
    total_orders += 1
    retries = 0
    success = False

    while retries <= MAX_RETRIES and not success:
        try:
            # Simulate failures
            if random.random() < 0.15:
                raise Exception("Temporary processing failure")
            if random.random() < 0.05:
                raise Exception("Permanent failure - invalid data")

            # Successful processing
            price_window.append(order["price"])
            successful_orders += 1
            running_avg = sum(price_window) / len(price_window)
            print(f"✅ Processed {order['orderId']} | Running avg price: {running_avg:.2f}")
            success = True
        except Exception as e:
            retries += 1
            if retries > MAX_RETRIES:
                failed_orders += 1
                send_to_dlq(order, str(e))
            else:
                delay = retries * 2
                print(f"🔄 Retry {retries} for {order['orderId']} in {delay}s due to {e}")
                time.sleep(delay)

# -----------------------------
# Main consumption loop
# -----------------------------
if __name__ == "__main__":
    # Start DLQ monitoring thread
    dlq_monitor = DLQMonitor()
    dlq_monitor.start()

    print("🎯 Order Consumer Started\nFeatures: Real-time aggregation, Retry, DLQ")
    try:
        while True:
            msg = consumer.poll(5.0)
            if msg is None:
                continue
            if msg.error():
                print("Error:", msg.error())
                continue

            order = msg.value()
            process_order(order)
            print(f"📊 Stats -> Total: {total_orders}, Success: {successful_orders}, Failed: {failed_orders}")
            print("-" * 60)

    except KeyboardInterrupt:
        print("\n🛑 Stopping consumer...")

    finally:
        consumer.close()
        dlq_producer.close()

