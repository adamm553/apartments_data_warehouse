import pytest
from apartments.loading import replace_bronze_day
from fake_db import FakeConnection

ROWS = [
    (
        "4JD67",
        "Mieszkanko pizza książula",
        469676,
        3,
        62,
        "ul. Menelska",
        "Szopienice-Burowiec",
        "Katowice",
        2,
        "2026-10-23",
    ),
    (
        "4ABC5",
        "Bylejakie mieszkanie z pleśnią",
        100001,
        6,
        120,
        "ul. Brudna",
        "Zawodzie",
        "Katowice",
        9,
        "2026-10-23",
    ),
]


def test_replace_bronze_day_deletes_day_then_inserts_rows():
    """Poprawnie usuwa rekordy z bronze i wstawia nowe w jednej transakcji."""
    # Arrange
    conn = FakeConnection()

    # Act
    replace_bronze_day(conn, ROWS, "2026-10-23")

    # Assert
    operations = [entry[0] for entry in conn.log]
    assert operations == ["execute", "executemany", "commit"]
    assert conn.log[0][2] == {"data": "2026-10-23"}
    assert conn.log[1][2] == ROWS


def test_replace_bronze_day_rolls_back_when_insert_fails():
    """Awaria INSERT wycofuje całą transakcję (także DELETE); wyjątek leci dalej do Airflow."""
    # Arrange
    conn = FakeConnection(fail_on_insert=True)

    # Act & Assert
    with pytest.raises(RuntimeError):
        replace_bronze_day(conn, ROWS, "2026-10-23")

    operations = [entry[0] for entry in conn.log]
    assert operations == ["execute", "rollback"]
