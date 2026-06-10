#!/usr/bin/env bash
# Stop the streaming Dataflow job — this is what stops the billing.
# Default is a graceful drain (finishes in-flight messages).
# Usage: ./04_stop_dataflow.sh [--cancel]   # --cancel stops immediately
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

MODE="drain"
[[ "${1:-}" == "--cancel" ]] && MODE="cancel"

JOB_ID="$(gcloud dataflow jobs list \
    --project "${PROJECT_ID}" \
    --region "${REGION}" \
    --status active \
    --filter "name=${DATAFLOW_JOB_NAME}" \
    --format 'value(id)' | head -n 1)"

if [[ -z "${JOB_ID}" ]]; then
    echo "No active job named '${DATAFLOW_JOB_NAME}' found — nothing is billing."
    exit 0
fi

echo ">>> ${MODE^}ing Dataflow job ${JOB_ID} ..."
gcloud dataflow jobs "${MODE}" "${JOB_ID}" \
    --project "${PROJECT_ID}" \
    --region "${REGION}"

echo "Requested ${MODE}. The worker VM shuts down within a few minutes;"
echo "verify the job shows Drained/Cancelled in the console before walking away."
