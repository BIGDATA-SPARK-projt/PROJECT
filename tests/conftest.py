"""Shared pytest fixtures for Haitham Spark 4.2.0 tests."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from fraud_streaming.config import load_config  # noqa: E402
from fraud_streaming.spark_session import build_spark_session  # noqa: E402


@pytest.fixture(scope="session")
def project_root() -> Path:
    return ROOT


@pytest.fixture(scope="session")
def local_cfg():
    return load_config(ROOT / "configs" / "streaming.local.yaml", apply_env=False)


@pytest.fixture(scope="session")
def spark(local_cfg):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    s = build_spark_session(
        local_cfg,
        app_name_override="fraud-m2-pytest",
        include_kafka_package=False,
        master_override="local[2]",
    )
    yield s
    s.stop()
