# EcomCloudRunFunctionWithCICD

An e-commerce event platform on Google Cloud, in two parts that share one
`order.created` event schema:

1. **Order ingestion API** (repo root) — an HTTP Cloud Run Function
   (`main.py`) that validates and enriches incoming order events.
2. **Real-time streaming analytics** ([`streaming/`](streaming/)) — a
   Faker-powered event generator publishing to **Pub/Sub**, a streaming
   **Dataflow** (Apache Beam) pipeline with dead-letter handling, and
   **BigQuery** fact tables for analytics. Includes start/stop/teardown
   scripts so the Dataflow job only bills while a demo is running.

See [`streaming/README.md`](streaming/README.md) for the architecture diagram,
cost model, and run instructions.
