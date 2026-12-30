"""Fixtures partagées : entraînement d'un petit modèle une seule fois."""

from __future__ import annotations

import pytest

from task3.train import run_training


@pytest.fixture(scope="session")
def trained_artifact_dir(tmp_path_factory):
    directory = tmp_path_factory.mktemp("task3_artifacts")
    run_training(n_rows=1500, fraud_rate=0.06, seed=123, artifact_dir=directory)
    return directory
