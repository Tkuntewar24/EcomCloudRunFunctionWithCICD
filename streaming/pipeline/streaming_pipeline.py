"""
Streaming Dataflow pipeline: Pub/Sub -> validate/enrich -> BigQuery.

Reads `order.created` JSON events from a Pub/Sub subscription, validates them
(same rules as the Cloud Run function in this repo), enriches them with
processing metadata, then writes:

  * one row per order        -> <dataset>.orders
  * one row per line item    -> <dataset>.order_items
  * unparseable/invalid msgs -> <dataset>.dead_letter_events

Run locally (free, for development):
    python streaming_pipeline.py \
        --project $PROJECT_ID \
        --subscription projects/$PROJECT_ID/subscriptions/$SUBSCRIPTION_ID \
        --dataset $BQ_DATASET \
        --runner DirectRunner --streaming

On Dataflow, use scripts/03_start_dataflow.sh.
"""

import argparse
import json
import logging
import uuid
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

REQUIRED_FIELDS = [
    "order_id", "customer_id", "items", "order_date",
    "shipping_address", "payment_method", "total_amount",
]
ADDRESS_FIELDS = ["line1", "city", "state", "postal_code", "country"]
ITEM_FIELDS = ["sku", "name", "qty", "unit_price"]

ORDERS_SCHEMA = {
    "fields": [
        {"name": "order_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "customer_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "customer_name", "type": "STRING"},
        {"name": "customer_email", "type": "STRING"},
        {"name": "order_date", "type": "TIMESTAMP"},
        {"name": "payment_method", "type": "STRING"},
        {"name": "total_amount", "type": "FLOAT64"},
        {"name": "items_count", "type": "INT64"},
        {"name": "ship_city", "type": "STRING"},
        {"name": "ship_state", "type": "STRING"},
        {"name": "ship_postal_code", "type": "STRING"},
        {"name": "ship_country", "type": "STRING"},
        {"name": "processing_id", "type": "STRING"},
        {"name": "processed_at", "type": "TIMESTAMP"},
    ]
}

ITEMS_SCHEMA = {
    "fields": [
        {"name": "order_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "sku", "type": "STRING"},
        {"name": "name", "type": "STRING"},
        {"name": "qty", "type": "INT64"},
        {"name": "unit_price", "type": "FLOAT64"},
        {"name": "line_total", "type": "FLOAT64"},
        {"name": "processed_at", "type": "TIMESTAMP"},
    ]
}

DEADLETTER_SCHEMA = {
    "fields": [
        {"name": "raw_payload", "type": "STRING"},
        {"name": "error", "type": "STRING"},
        {"name": "ingested_at", "type": "TIMESTAMP"},
    ]
}


def validate(data: dict):
    """Same validation contract as utils/order_utils.validate_payload."""
    missing = [f for f in REQUIRED_FIELDS if f not in data]
    if missing:
        raise ValueError(f"Missing fields: {missing}")

    items = data["items"]
    if not isinstance(items, list) or not items:
        raise ValueError("`items` must be a non-empty list")
    for i, it in enumerate(items):
        for key in ITEM_FIELDS:
            if key not in it:
                raise ValueError(f"Item[{i}] missing '{key}'")
        if not isinstance(it["qty"], int) or it["qty"] <= 0:
            raise ValueError(f"Item[{i}].qty must be a positive integer")
        if not isinstance(it["unit_price"], (int, float)) or it["unit_price"] < 0:
            raise ValueError(f"Item[{i}].unit_price must be non-negative")

    addr = data["shipping_address"]
    if not isinstance(addr, dict):
        raise ValueError("`shipping_address` must be an object")
    for field in ADDRESS_FIELDS:
        if field not in addr:
            raise ValueError(f"`shipping_address` missing '{field}'")

    if not isinstance(data["payment_method"], str):
        raise ValueError("`payment_method` must be a string")
    if not isinstance(data["total_amount"], (int, float)):
        raise ValueError("`total_amount` must be a number")

    computed = sum(it["qty"] * it["unit_price"] for it in items)
    if round(computed, 2) != round(data["total_amount"], 2):
        raise ValueError(
            f"total_amount mismatch: expected {computed:.2f}, "
            f"got {data['total_amount']:.2f}"
        )


class ParseAndValidate(beam.DoFn):
    """Parse raw Pub/Sub bytes; route bad messages to a dead-letter output."""

    VALID = "valid"
    INVALID = "invalid"

    def process(self, element: bytes):
        raw = element.decode("utf-8", errors="replace")
        try:
            data = json.loads(raw)
            validate(data)
            yield data
        except Exception as exc:  # noqa: BLE001 - anything bad goes to dead letter
            yield beam.pvalue.TaggedOutput(self.INVALID, {
                "raw_payload": raw[:8192],
                "error": str(exc),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            })


class Enrich(beam.DoFn):
    """Attach processing metadata, mirroring order_utils.enrich_payload."""

    def process(self, order: dict):
        order["processing_id"] = uuid.uuid4().hex
        order["processed_at"] = datetime.now(timezone.utc).isoformat()
        yield order


def to_order_row(order: dict) -> dict:
    addr = order["shipping_address"]
    return {
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "customer_name": order.get("customer_name"),
        "customer_email": order.get("customer_email"),
        "order_date": order["order_date"],
        "payment_method": order["payment_method"],
        "total_amount": float(order["total_amount"]),
        "items_count": len(order["items"]),
        "ship_city": addr["city"],
        "ship_state": addr["state"],
        "ship_postal_code": addr["postal_code"],
        "ship_country": addr["country"],
        "processing_id": order["processing_id"],
        "processed_at": order["processed_at"],
    }


def to_item_rows(order: dict):
    for it in order["items"]:
        yield {
            "order_id": order["order_id"],
            "sku": it["sku"],
            "name": it["name"],
            "qty": it["qty"],
            "unit_price": float(it["unit_price"]),
            "line_total": round(it["qty"] * it["unit_price"], 2),
            "processed_at": order["processed_at"],
        }


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--subscription", required=True,
                        help="Full path: projects/<p>/subscriptions/<s>")
    parser.add_argument("--dataset", required=True, help="BigQuery dataset ID")
    args, beam_args = parser.parse_known_args()

    options = PipelineOptions(beam_args, save_main_session=True)
    options.view_as(StandardOptions).streaming = True
    project = options.get_all_options().get("project")

    def table(name):
        return f"{project}:{args.dataset}.{name}"

    with beam.Pipeline(options=options) as p:
        parsed = (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
                subscription=args.subscription)
            | "ParseAndValidate" >> beam.ParDo(
                ParseAndValidate()).with_outputs(
                    ParseAndValidate.INVALID, main=ParseAndValidate.VALID)
        )

        enriched = parsed[ParseAndValidate.VALID] | "Enrich" >> beam.ParDo(Enrich())

        (enriched
         | "ToOrderRow" >> beam.Map(to_order_row)
         | "WriteOrders" >> beam.io.WriteToBigQuery(
             table("orders"),
             schema=ORDERS_SCHEMA,
             create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
             write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND))

        (enriched
         | "ToItemRows" >> beam.FlatMap(to_item_rows)
         | "WriteOrderItems" >> beam.io.WriteToBigQuery(
             table("order_items"),
             schema=ITEMS_SCHEMA,
             create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
             write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND))

        (parsed[ParseAndValidate.INVALID]
         | "WriteDeadLetter" >> beam.io.WriteToBigQuery(
             table("dead_letter_events"),
             schema=DEADLETTER_SCHEMA,
             create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
             write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND))


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
