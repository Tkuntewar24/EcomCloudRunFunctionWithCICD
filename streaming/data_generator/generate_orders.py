"""
Faker-based e-commerce order event generator.

Publishes JSON `order.created` events to a Pub/Sub topic at a configurable
rate. The payload schema matches what the Cloud Run function in this repo
validates (see utils/order_utils.py), so the whole project shares one schema.

A small percentage of intentionally malformed events can be injected with
--bad-record-rate to demonstrate the pipeline's dead-letter handling.

Usage:
    python generate_orders.py --project my-project --topic ecom-orders \
        --rate 2 --duration 300 --bad-record-rate 0.05
"""

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from google.cloud import pubsub_v1

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("order_generator")

fake = Faker()

PAYMENT_METHODS = ["credit_card", "debit_card", "upi", "paypal", "cod", "wallet"]

CATALOG = [
    {"sku": "ELEC-1001", "name": "Wireless Mouse", "unit_price": 24.99},
    {"sku": "ELEC-1002", "name": "Mechanical Keyboard", "unit_price": 89.50},
    {"sku": "ELEC-1003", "name": "USB-C Hub", "unit_price": 39.00},
    {"sku": "ELEC-1004", "name": "Noise Cancelling Headphones", "unit_price": 199.99},
    {"sku": "HOME-2001", "name": "Coffee Maker", "unit_price": 64.75},
    {"sku": "HOME-2002", "name": "Air Fryer", "unit_price": 119.00},
    {"sku": "BOOK-3001", "name": "Data Engineering Handbook", "unit_price": 45.20},
    {"sku": "BOOK-3002", "name": "Python Cookbook", "unit_price": 38.99},
    {"sku": "WEAR-4001", "name": "Running Shoes", "unit_price": 84.90},
    {"sku": "WEAR-4002", "name": "Rain Jacket", "unit_price": 72.30},
]


def build_order() -> dict:
    """Build one valid order payload using Faker."""
    items = []
    for product in random.sample(CATALOG, k=random.randint(1, 4)):
        items.append({
            "sku": product["sku"],
            "name": product["name"],
            "qty": random.randint(1, 5),
            "unit_price": product["unit_price"],
        })
    total = round(sum(i["qty"] * i["unit_price"] for i in items), 2)

    return {
        "order_id": f"ORD-{uuid.uuid4().hex[:12].upper()}",
        "customer_id": f"CUST-{fake.random_number(digits=6, fix_len=True)}",
        "customer_name": fake.name(),
        "customer_email": fake.email(),
        "order_date": datetime.now(timezone.utc).isoformat(),
        "items": items,
        "shipping_address": {
            "line1": fake.street_address(),
            "city": fake.city(),
            "state": fake.state(),
            "postal_code": fake.postcode(),
            "country": fake.current_country_code(),
        },
        "payment_method": random.choice(PAYMENT_METHODS),
        "total_amount": total,
    }


def corrupt_order(order: dict) -> dict:
    """Break a valid order in one random way to exercise dead-letter handling."""
    mutation = random.choice(["drop_field", "bad_total", "empty_items"])
    if mutation == "drop_field":
        order.pop(random.choice(["order_id", "customer_id", "payment_method"]))
    elif mutation == "bad_total":
        order["total_amount"] = round(order["total_amount"] + 13.37, 2)
    else:
        order["items"] = []
    return order


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument("--topic", required=True, help="Pub/Sub topic ID")
    parser.add_argument("--rate", type=float, default=1.0,
                        help="Messages per second (default 1)")
    parser.add_argument("--duration", type=int, default=60,
                        help="How long to run, in seconds (default 60)")
    parser.add_argument("--bad-record-rate", type=float, default=0.05,
                        help="Fraction of intentionally invalid events (default 0.05)")
    args = parser.parse_args()

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project, args.topic)

    interval = 1.0 / args.rate
    deadline = time.monotonic() + args.duration
    sent = bad = 0

    logger.info("Publishing to %s at %.1f msg/s for %ds",
                topic_path, args.rate, args.duration)

    while time.monotonic() < deadline:
        order = build_order()
        if random.random() < args.bad_record_rate:
            order = corrupt_order(order)
            bad += 1

        data = json.dumps(order).encode("utf-8")
        publisher.publish(topic_path, data=data, event_type="order.created")
        sent += 1
        if sent % 25 == 0:
            logger.info("Published %d events so far (%d invalid)", sent, bad)
        time.sleep(interval)

    logger.info("Done. Published %d events (%d intentionally invalid).", sent, bad)


if __name__ == "__main__":
    main()
