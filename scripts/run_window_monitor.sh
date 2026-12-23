#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/env.sh"

cd "${PROJECT_ROOT}"
exec "${PYSPARK_PYTHON}" -m fraud_streaming.jobs.window_monitor_job "$@"
