#!/usr/bin/env bash
# Start the streaming Dataflow job.
# NOTE: billing starts when this job is running (~1 small worker VM).
# Stop it with 04_stop_dataflow.sh as soon as your demo is done.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

echo ">>> Launching Dataflow job '${DATAFLOW_JOB_NAME}' in ${REGION} ..."
python "${SCRIPT_DIR}/../pipeline/streaming_pipeline.py" \
    --subscription "projects/${PROJECT_ID}/subscriptions/${SUBSCRIPTION_ID}" \
    --dataset "${BQ_DATASET}" \
    --runner DataflowRunner \
    --project "${PROJECT_ID}" \
    --region "${REGION}" \
    --job_name "${DATAFLOW_JOB_NAME}" \
    --temp_location "gs://${GCS_BUCKET}/temp" \
    --staging_location "gs://${GCS_BUCKET}/staging" \
    --machine_type "${DATAFLOW_MACHINE_TYPE}" \
    --num_workers 1 \
    --max_num_workers "${DATAFLOW_MAX_WORKERS}" \
    --streaming

echo
echo "Job submitted. Watch it at:"
echo "  https://console.cloud.google.com/dataflow/jobs?project=${PROJECT_ID}"
echo
echo "REMINDER: run ./04_stop_dataflow.sh when you're done to stop billing."
