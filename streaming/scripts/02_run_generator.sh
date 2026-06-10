#!/usr/bin/env bash
# Run the Faker event generator from your local machine (free).
# Usage: ./02_run_generator.sh [rate msgs/sec] [duration seconds]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

RATE="${1:-2}"
DURATION="${2:-300}"

python "${SCRIPT_DIR}/../data_generator/generate_orders.py" \
    --project "${PROJECT_ID}" \
    --topic "${TOPIC_ID}" \
    --rate "${RATE}" \
    --duration "${DURATION}" \
    --bad-record-rate 0.05
