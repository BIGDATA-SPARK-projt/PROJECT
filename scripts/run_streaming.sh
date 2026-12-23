#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/env.sh"

CONFIG="${1:-configs/streaming.local.yaml}"
shift || true

cd "${PROJECT_ROOT}"
exec "${PYSPARK_PYTHON}" -m fraud_streaming.jobs.streaming_job --config "${CONFIG}" "$@"
