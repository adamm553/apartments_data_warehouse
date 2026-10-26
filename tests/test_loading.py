import pytest
from apartments.loading import BRONZE_KEYS, offers_to_bronze_rows, replace_bronze_day
from apartments.parsing import parse_listing_item
from fake_db import FakeConnection
from otodom_data import listing_item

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


def test_offers_to_bronze_rows_reversed_dict_returns_correct_values():
    """Słownik w odwróconej kolejności zwraca listę krotek w dobrej kolejności."""
    # Arrange
    offer = parse_listing_item(listing_item(), "2026-10-26")
    shuffled = dict(reversed(list(offer.items())))

    # Act
    result = offers_to_bronze_rows([shuffled])

    # Assert
    assert result == [tuple(offer[key] for key in BRONZE_KEYS)]


def test_offers_to_bronze_rows_no_key_raises_key_error():
    """Słownik bez klucza rzuca KeyError"""
    # Arrange
    offer = parse_listing_item(listing_item(), "2026-10-26")
    del offer["Tytuł"]

    # Act
    with pytest.raises(KeyError, match="Tytuł"):
        offers_to_bronze_rows([offer])
