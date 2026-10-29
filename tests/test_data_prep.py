from datetime import date

import pandas as pd
from data_prep import (
    duration_offer_label,
    new_offers_last_days,
    top_districts_by_offers,
)


def new_offers(rows: list[tuple[str, date, int]]) -> pd.DataFrame:
    """DataFrame jak z widoku `gold_new_offers_by_district`: (dzielnica, najst_data, liczba_ofert).

    Daty jako `datetime.date`, tak jak zwraca je baza (kolumna `object` w pandas).
    """
    return pd.DataFrame(rows, columns=["dzielnica", "najst_data", "liczba_ofert"])


def median_offers(rows: list[tuple[str, date, int]]) -> pd.DataFrame:
    """DataFrame jak z widoku `gold_median_price_by_district`: (dzien, dzielnica, liczba_ofert, mediana_ceny_m2)

    Daty jako `datetime.date`, tak jak zwraca je baza (kolumna `object` w pandas).
    """
    return pd.DataFrame(
        rows, columns=["dzien", "dzielnica", "liczba_ofert", "mediana_ceny_m2"]
    )


def duration_offers(rows: list[tuple[str, str, float, int]]) -> pd.DataFrame:
    """DataFrame jak z widoku `gold_time_on_market`: (miasto, dzielnica, mediana_wiszenia_ofert, liczba_ofert)"""
    return pd.DataFrame(
        rows, columns=["miasto", "dzielnica", "mediana_wiszenia_ofert", "liczba_ofert"]
    )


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


def test_new_offers_last_days_test_on_copy_does_not_modify_input():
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


def test_top_districts_by_offers_top_n_returns_n_values():
    # Arrange
    df = median_offers(
        [
            (date(2026, 10, 27), "A", 100, 12000),
            (date(2026, 10, 27), "B", 200, 10000),
            (date(2026, 10, 27), "C", 300, 15000),
        ]
    )

    # Act
    result = top_districts_by_offers(df, n=2)

    # Assert
    assert result == ["C", "B"]


def test_top_districts_by_offers_top_n_fewer_districts_than_n_returns_all():
    # Arrange
    df = median_offers(
        [
            (date(2026, 10, 27), "A", 100, 12000),
            (date(2026, 10, 27), "B", 200, 10000),
            (date(2026, 10, 27), "C", 300, 15000),
        ]
    )

    # Act
    result = top_districts_by_offers(df, n=4)

    # Assert
    assert result == ["C", "B", "A"]


def test_duration_offer_label_returns_dataframe():
    # Arrange
    df = duration_offers(
        [
            ("Katowice", "Bogucice", 3.0, 12),
        ]
    )

    # Act
    result = duration_offer_label(df)

    # Assert
    assert result.to_dict("records") == [
        {
            "miasto": "Katowice",
            "dzielnica": "Bogucice",
            "mediana_wiszenia_ofert": 3.0,
            "liczba_ofert": 12,
            "etykieta": "Bogucice (n=12)",
        },
    ]


def test_duration_offer_label_test_on_copy_does_not_modify_input():
    # Arrange
    df = duration_offers(
        [
            ("Katowice", "Bogucice", 3.0, 12),
        ]
    )
    przed = df.copy()

    # Act
    duration_offer_label(df)

    # Assert
    pd.testing.assert_frame_equal(df, przed)
