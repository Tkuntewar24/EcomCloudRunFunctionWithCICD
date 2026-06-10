#!/usr/bin/env bash
# One-time infrastructure setup. Everything created here is free or
# near-free while idle (Pub/Sub, BigQuery storage, an empty GCS bucket).
# The only resource that really costs money — the Dataflow job — is
# started/stopped separately with 03_start_dataflow.sh / 04_stop_dataflow.sh.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

echo ">>> Enabling required APIs on ${PROJECT_ID} ..."
gcloud services enable \
    pubsub.googleapis.com \
    dataflow.googleapis.com \
    bigquery.googleapis.com \
    storage.googleapis.com \
    --project "${PROJECT_ID}"

echo ">>> Creating Pub/Sub topic + subscription ..."
gcloud pubsub topics create "${TOPIC_ID}" \
    --project "${PROJECT_ID}" || echo "    topic already exists"
gcloud pubsub subscriptions create "${SUBSCRIPTION_ID}" \
    --topic "${TOPIC_ID}" \
    --ack-deadline 60 \
    --project "${PROJECT_ID}" || echo "    subscription already exists"

echo ">>> Creating GCS bucket for Dataflow staging/temp ..."
gcloud storage buckets create "gs://${GCS_BUCKET}" \
    --project "${PROJECT_ID}" \
    --location "${REGION}" \
    --uniform-bucket-level-access || echo "    bucket already exists"

echo ">>> Creating BigQuery dataset ..."
bq --project_id "${PROJECT_ID}" mk \
    --dataset \
    --location "${REGION}" \
    --description "E-commerce streaming analytics (Pub/Sub -> Dataflow -> BQ)" \
    "${BQ_DATASET}" || echo "    dataset already exists"

echo
echo "Setup complete. Tables are auto-created by the pipeline on first write."
echo "Next steps:"
echo "  ./03_start_dataflow.sh     # start the streaming job (costs money while running)"
echo "  ./02_run_generator.sh      # publish Faker events"
echo "  ./04_stop_dataflow.sh      # ALWAYS run this when you're done"
