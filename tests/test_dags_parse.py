"""Every demo Dag must import cleanly on Airflow 3.4.0."""

from __future__ import annotations

from pathlib import Path

import pytest

from airflow.dag_processing.dagbag import DagBag

DAGS_FOLDER = Path(__file__).resolve().parent.parent / "dags"

EXPECTED_DAG_IDS = {
    "demo_01_refine_estimate",
    "demo_02a_fixed_count",
    "demo_02b_never_converges",
    "demo_03_llm_review_loop",
    "demo_04_paginate_api",
}


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    # Airflow 3.4 ships example Dags as a separate bundle, so DagBag no longer takes include_examples.
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}


def test_expected_dag_ids(dagbag: DagBag) -> None:
    assert set(dagbag.dag_ids) == EXPECTED_DAG_IDS
