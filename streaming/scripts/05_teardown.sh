#!/usr/bin/env bash
# Delete ALL project resources (Pub/Sub, BigQuery dataset, GCS bucket).
# Run this when you're completely done with the project to guarantee $0.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

read -r -p "This deletes topic, subscription, dataset '${BQ_DATASET}' (all data!) and bucket. Continue? [y/N] " ans
[[ "${ans}" =~ ^[Yy]$ ]] || { echo "Aborted."; exit 1; }

echo ">>> Stopping any active Dataflow job first ..."
"${SCRIPT_DIR}/04_stop_dataflow.sh" --cancel || true

echo ">>> Deleting Pub/Sub resources ..."
gcloud pubsub subscriptions delete "${SUBSCRIPTION_ID}" --project "${PROJECT_ID}" || true
gcloud pubsub topics delete "${TOPIC_ID}" --project "${PROJECT_ID}" || true

echo ">>> Deleting BigQuery dataset ..."
bq --project_id "${PROJECT_ID}" rm -r -f -d "${BQ_DATASET}" || true

echo ">>> Deleting GCS bucket ..."
gcloud storage rm -r "gs://${GCS_BUCKET}" || true

echo "Teardown complete."
