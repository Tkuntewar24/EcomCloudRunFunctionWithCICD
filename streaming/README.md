# E-commerce Real-Time Streaming Analytics Pipeline

Real-time order analytics on Google Cloud: synthetic order events are generated
with **Faker**, published to **Pub/Sub**, processed by a streaming **Dataflow**
(Apache Beam, Python) job, and landed in **BigQuery** — with invalid events
routed to a dead-letter table instead of crashing the pipeline.

```
┌──────────────────┐     ┌──────────┐     ┌─────────────────────┐     ┌──────────────────────┐
│  Faker generator │ --> │  Pub/Sub │ --> │  Dataflow (Beam)    │ --> │  BigQuery            │
│  (local, free)   │     │  topic + │     │  parse → validate   │     │  • orders            │
│  order.created   │     │  sub     │     │  → enrich → fan-out │     │  • order_items       │
└──────────────────┘     └──────────┘     │  invalid msgs ──────┼──-> │  • dead_letter_events│
                                          └─────────────────────┘     └──────────────────────┘
```

The event schema is the same `order.created` payload validated by the Cloud Run
function at the root of this repo, so the whole repo models one e-commerce
platform.

## Layout

| Path | Purpose |
|---|---|
| `config.env` | All project/resource names in one place — edit `PROJECT_ID` here |
| `data_generator/generate_orders.py` | Faker-based event generator (runs locally) |
| `pipeline/streaming_pipeline.py` | Apache Beam streaming pipeline |
| `scripts/01..05_*.sh` | Lifecycle scripts: setup → run → start → stop → teardown |

## Cost model — start and stop at will

The design separates **idle-cheap** resources from the **one thing that bills
by the hour**:

| Resource | Cost while idle | Cost while running a demo |
|---|---|---|
| Pub/Sub topic/subscription | $0 | Pennies (free tier: 10 GB/month) |
| BigQuery dataset/tables | ~$0 (tiny storage, free tier 10 GB) | ~$0 (streaming inserts on a few MB) |
| GCS staging bucket | ~$0 | ~$0 |
| **Dataflow streaming job** | **$0 — it doesn't exist when stopped** | ~$0.10–0.15/hour (1 × `e2-medium`, autoscaling capped at 1 worker) |

So a 30-minute demo costs roughly **5–10 cents**. The permanent footprint
(topic, dataset, bucket) stays in your project for screenshots and queries at
essentially no cost.

**The rule: `04_stop_dataflow.sh` is the off switch.** Everything else can stay.

## How to run

Prereqs: `gcloud` CLI authenticated (`gcloud auth login` and
`gcloud auth application-default login`), Python 3.9+, billing enabled.

```bash
cd streaming
# 0. Edit config.env: set PROJECT_ID (and REGION if you want)
pip install -r data_generator/requirements.txt -r pipeline/requirements.txt
chmod +x scripts/*.sh

./scripts/01_setup_infra.sh      # one-time: APIs, topic, sub, dataset, bucket
./scripts/03_start_dataflow.sh   # billing starts (~2-3 min until job is running)
./scripts/02_run_generator.sh 2 300   # 2 events/sec for 5 minutes
# ... query BigQuery, take screenshots ...
./scripts/04_stop_dataflow.sh    # billing stops (graceful drain)
```

When you're permanently done: `./scripts/05_teardown.sh` deletes everything.

### Zero-cost local development

The same pipeline runs locally with the DirectRunner (Pub/Sub and BQ still
real, Dataflow not involved):

```bash
source config.env
python pipeline/streaming_pipeline.py \
    --subscription "projects/${PROJECT_ID}/subscriptions/${SUBSCRIPTION_ID}" \
    --dataset "${BQ_DATASET}" \
    --runner DirectRunner --project "${PROJECT_ID}" \
    --temp_location "gs://${GCS_BUCKET}/temp"
```

## Demo queries

```sql
-- Revenue by payment method
SELECT payment_method, COUNT(*) AS orders, ROUND(SUM(total_amount), 2) AS revenue
FROM `ecom_analytics.orders`
GROUP BY payment_method ORDER BY revenue DESC;

-- Top-selling products
SELECT sku, name, SUM(qty) AS units_sold, ROUND(SUM(line_total), 2) AS revenue
FROM `ecom_analytics.order_items`
GROUP BY sku, name ORDER BY revenue DESC LIMIT 10;

-- Orders per minute (shows the "real-time" part during a live demo)
SELECT TIMESTAMP_TRUNC(processed_at, MINUTE) AS minute, COUNT(*) AS orders
FROM `ecom_analytics.orders`
GROUP BY minute ORDER BY minute DESC;

-- Data-quality monitoring: what failed validation and why
SELECT error, COUNT(*) AS occurrences
FROM `ecom_analytics.dead_letter_events`
GROUP BY error ORDER BY occurrences DESC;
```

## Talking points for the resume / interviews

- Built a real-time streaming ETL pipeline on GCP (Pub/Sub → Dataflow/Apache
  Beam → BigQuery) processing synthetic e-commerce order events.
- Implemented schema validation with a dead-letter pattern so malformed events
  land in a quarantine table for data-quality monitoring instead of failing
  the pipeline.
- Normalized nested order payloads into fact tables (`orders`,
  `order_items`) for SQL analytics in BigQuery.
- Designed for cost control: capped autoscaling, small machine type, and
  scripted start/drain lifecycle so the pipeline runs on demand.
