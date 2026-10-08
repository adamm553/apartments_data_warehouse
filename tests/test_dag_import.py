from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
if not airflow.__version__.startswith("2."):
    # Produkcja działa na Airflow 2.10 (patrz docker-compose.yaml); API DagBag w 3.x jest inne.
    pytest.skip(
        f"Test wymaga Airflow 2.x, zainstalowany: {airflow.__version__}",
        allow_module_level=True,
    )

from airflow.models import DagBag

DAGS_FOLDER = Path(__file__).parent.parent / "dags"


def test_dag_imports_without_errors():
    """Airflow wczytuje folder dags/ bez błędów importu i znajduje DAG apartment_scrapper."""
    # Act
    dagbag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)

    # Assert
    assert dagbag.import_errors == {}
    assert "apartment_scrapper" in dagbag.dags
