from datetime import date

import pandas as pd
from data_prep import new_offers_last_days


def new_offers(rows: list[tuple[str, date, int]]) -> pd.DataFrame:
    """DataFrame jak z widoku `gold_new_offers_by_district`: (dzielnica, najst_data, liczba_ofert).

    Daty jako `datetime.date`, tak jak zwraca je baza (kolumna `object` w pandas).
    """
    return pd.DataFrame(rows, columns=["dzielnica", "najst_data", "liczba_ofert"])


def test_new_offers_last_days_sums_per_district_sorted_desc():
    """Oferty z kilku dni w oknie sumują się per dzielnica, a wynik jest posortowany malejąco."""
    # Arrange
    df = new_offers(
        [
            ("A", date(2026, 10, 1), 3),
            ("A", date(2026, 10, 26), 2),
            ("B", date(2026, 10, 26), 4),
            ("C", date(2026, 10, 20), 1),
        ]
    )

    # Act
    result = new_offers_last_days(df, days=30)

    # Assert
    assert result.to_dict("records") == [
        {"dzielnica": "A", "liczba_ofert": 5},
        {"dzielnica": "B", "liczba_ofert": 4},
        {"dzielnica": "C", "liczba_ofert": 1},
    ]


def test_new_offers_last_days_doesnt_sum_offers_outside_of_scope():
    """Oferta spoza okna czasowego nie jest liczona"""
    # Arrange
    df = new_offers(
        [
            ("A", date(2026, 10, 19), 3),
            ("A", date(2026, 10, 25), 4),
            ("B", date(2026, 10, 26), 2),
            ("B", date(2026, 10, 25), 2),
        ]
    )
    # Act
    result = new_offers_last_days(df, days=7)

    # Assert
    assert result.to_dict("records") == [
        {"dzielnica": "A", "liczba_ofert": 4},
        {"dzielnica": "B", "liczba_ofert": 4},
    ]


def test_new_offers_last_days_one_day_returns_sum_from_last_day():
    """Oferty z ostatniego dnia są sumowane"""
    # Arrange
    df = new_offers(
        [
            ("A", date(2026, 10, 1), 3),
            ("A", date(2026, 10, 26), 2),
            ("B", date(2026, 10, 26), 4),
            ("C", date(2026, 10, 20), 1),
        ]
    )
    # Act
    result = new_offers_last_days(df, days=1)

    # Assert
    assert result.to_dict("records") == [
        {"dzielnica": "B", "liczba_ofert": 4},
        {"dzielnica": "A", "liczba_ofert": 2},
    ]


def test_new_offers_last_days_test_on_copy_returns_error():
    # Arrange
    df = new_offers(
        [
            ("A", date(2026, 10, 19), 3),
            ("A", date(2026, 10, 25), 4),
            ("B", date(2026, 10, 26), 2),
            ("B", date(2026, 10, 25), 2),
        ]
    )
    przed = df.copy()

    # Act
    new_offers_last_days(df, days=7)

    # Assert
    pd.testing.assert_frame_equal(df, przed)
