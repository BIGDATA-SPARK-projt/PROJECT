#!/usr/bin/env bash
# Shared runtime environment helper for Haitham (Spark 4.2.0 requires Java 17).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ -z "${JAVA_HOME:-}" || "${JAVA_HOME}" == *"java-11"* ]]; then
  if [[ -d "/usr/lib/jvm/java-17-openjdk-amd64" ]]; then
    export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"
  fi
fi

export SPARK_HOME="${SPARK_HOME:-${HOME}/.local/opt/spark-4.2.0-bin-hadoop3}"
export VENV_DIR="${VENV_DIR:-${HOME}/.venvs/fraud-m2}"

if [[ -x "${VENV_DIR}/bin/python" ]]; then
  export PYSPARK_PYTHON="${VENV_DIR}/bin/python"
  export PYSPARK_DRIVER_PYTHON="${VENV_DIR}/bin/python"
else
  export PYSPARK_PYTHON="$(command -v python3)"
  export PYSPARK_DRIVER_PYTHON="$(command -v python3)"
fi

PY4J_ZIP="$(ls "${SPARK_HOME}"/python/lib/py4j-*.zip 2>/dev/null | head -n 1 || true)"
export PYTHONPATH="${PROJECT_ROOT}/src:${SPARK_HOME}/python:${PY4J_ZIP}:${PYTHONPATH:-}"
export PATH="${JAVA_HOME}/bin:${SPARK_HOME}/bin:${PATH}"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PROJECT_ROOT
