import json
import time
import random
import logging
from datetime import datetime
from faker import Faker
from google.cloud import pubsub_v1
from dotenv import load_dotenv
import os

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

fake = Faker("pt_BR")

PROJECT_ID    = os.getenv("GCP_PROJECT")
TOPIC_ID      = os.getenv("PUBSUB_TOPIC")

PRODUCTS = [
    {"id": "P001", "name": "Smartphone",    "category": "electronics",  "price": 1299.99},
    {"id": "P002", "name": "Running Shoes", "category": "sports",       "price": 299.99},
    {"id": "P003", "name": "Coffee Maker",  "category": "appliances",   "price": 189.99},
    {"id": "P004", "name": "Python Book",   "category": "books",        "price": 89.99},
    {"id": "P005", "name": "Yoga Mat",      "category": "sports",       "price": 79.99},
    {"id": "P006", "name": "Headphones",    "category": "electronics",  "price": 499.99},
    {"id": "P007", "name": "Blender",       "category": "appliances",   "price": 149.99},
    {"id": "P008", "name": "Watch",         "category": "accessories",  "price": 899.99},
    {"id": "P009", "name": "Backpack",      "category": "accessories",  "price": 199.99},
    {"id": "P010", "name": "Desk Lamp",     "category": "furniture",    "price": 129.99},
]

ORDER_STATUSES = [
    "created", "payment_received", "processing",
    "shipped", "delivered", "cancelled"
]

PAYMENT_TYPES = ["credit_card", "debit_card", "boleto", "pix"]

BRAZILIAN_STATES = [
    "SP", "RJ", "MG", "RS", "PR",
    "SC", "BA", "GO", "PE", "CE"
]

def generate_order_event() -> dict:
    product  = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    status   = random.choice(ORDER_STATUSES)

    return {
        "event_id":        fake.uuid4(),
        "order_id":        f"ORD-{fake.numerify('######')}",
        "customer_id":     f"CUST-{fake.numerify('####')}",
        "customer_name":   fake.name(),
        "customer_email":  fake.email(),
        "customer_state":  random.choice(BRAZILIAN_STATES),
        "customer_city":   fake.city(),
        "product_id":      product["id"],
        "product_name":    product["name"],
        "category":        product["category"],
        "quantity":        quantity,
        "unit_price":      product["price"],
        "total_amount":    round(product["price"] * quantity, 2),
        "payment_type":    random.choice(PAYMENT_TYPES),
        "order_status":    status,
        "is_delivered":    status == "delivered",
        "event_timestamp": datetime.utcnow().isoformat() + "Z",
    }

def publish_event(publisher, topic_path: str, event: dict) -> None:
    data = json.dumps(event).encode("utf-8")
    future = publisher.publish(
        topic_path,
        data=data,
        order_id=event["order_id"],
        category=event["category"],
        status=event["order_status"],
    )
    future.result()

def main(events_per_second: int = 2, total_events: int = 500):
    publisher  = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

    logger.info(f"Publishing to: {topic_path}")
    logger.info(f"Rate: {events_per_second} events/sec | Total: {total_events}")

    published = 0
    interval  = 1.0 / events_per_second

    while published < total_events:
        event = generate_order_event()

        try:
            publish_event(publisher, topic_path, event)
            published += 1
            logger.info(
                f"[{published}/{total_events}] "
                f"{event['order_id']} | "
                f"{event['product_name']} | "
                f"R${event['total_amount']} | "
                f"{event['order_status']}"
            )
        except Exception as e:
            logger.error(f"Failed to publish: {e}")

        time.sleep(interval)

    logger.info(f"Done. Published {published} events.")

if __name__ == "__main__":
    main(
        events_per_second=2,
        total_events=500
    )