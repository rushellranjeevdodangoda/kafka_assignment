import time
import random
from confluent_kafka.avro import AvroProducer, load
from datetime import datetime

# -----------------------------
# Config
# -----------------------------
BOOTSTRAP_SERVERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
ORDERS_TOPIC = "orders"

# -----------------------------
# Load Avro schema
# -----------------------------
value_schema = load("order.avsc")  # your order schema JSON

# -----------------------------
# Avro Producer
# -----------------------------
producer_config = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "schema.registry.url": SCHEMA_REGISTRY_URL
}

producer = AvroProducer(producer_config, default_value_schema=value_schema)

# -----------------------------
# Sample products
# -----------------------------
products = ["Laptop", "Mouse", "Keyboard", "Monitor", "Headphones", "Tablet", "Phone"]

order_id = 1

# -----------------------------
# Produce orders
# -----------------------------
try:
    print("🚀 Starting to produce orders...")
    while True:
        order = {
            "orderId": f"ORD{order_id:04d}",
            "product": random.choice(products),
            "price": round(random.uniform(10.0, 1000.0), 2)
        }

        # Produce to Kafka
        producer.produce(topic=ORDERS_TOPIC, value=order)
        producer.flush()  # ensure delivery

        print(f"📤 Produced: {order['orderId']} - {order['product']} - ${order['price']:.2f}")

        order_id += 1
        time.sleep(2)  # produce one order every 2 seconds

except KeyboardInterrupt:
    print("\n🛑 Stopping producer...")
