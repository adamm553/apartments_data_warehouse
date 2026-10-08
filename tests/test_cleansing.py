import pandas as pd
import pytest
from apartments.cleansing import (
    clean_area,
    clean_floor,
    clean_offers,
    clean_price,
    clean_rooms,
    clean_street,
)


@pytest.mark.parametrize(
    "floor, expected",
    [
        ("parter", 0),
        ("Parter", 0),
        ("Brak danych", -1),
        ("3 piętro", 3),
        ("10+ piętro", 10),
        ("suterena", -1),
        (None, None),
    ],
    ids=[
        "parter",
        "parter_upper",
        "no_data",
        "3rd_floor",
        "10_plus_floor",
        "no_digits",
        "none_floors",
    ],
)
def test_clean_floor(floor, expected):
    """Tekst piętra z Otodom zamieniamy na liczbę (parter = 0, 3 piętro = 3)"""
    # Act
    result = clean_floor(floor)

    # Assert
    assert result == expected


@pytest.mark.parametrize(
    "rooms, expected",
    [
        ("2 pokoje", 2),
        ("1 pokój", 1),
        ("Brak pokoi", None),
        ("6 pokoi", 6),
        (None, None),
    ],
    ids=["two_rooms", "one_room", "no_room", "six_rooms", "none_rooms"],
)
def test_clean_rooms(rooms, expected):
    # Act
    result = clean_rooms(rooms)

    # Assert
    assert result == expected


@pytest.mark.parametrize(
    "area, expected",
    [
        ("34,5 m²", 34.5),
        ("22 m²", 22),
        ("56.5", 56.5),
        ("trzydzieści dziewięć", None),
        (None, None),
    ],
    ids=[
        "value_with_comma",
        "value_without_comma",
        "value_without_m2",
        "value_string",
        "value_none",
    ],
)
def test_clean_area(area, expected):
    # Act
    result = clean_area(area)

    # Assert
    assert result == expected


@pytest.mark.parametrize(
    "price, expected",
    [
        ("1\xa0179\xa0000\xa0zł", 1179000),
        ("1\xa0339\xa0038,30\xa0zł", 1339038),
        (None, None),
        ("Zapytaj o cenę", None),
    ],
    ids=["normal_price", "round_price", "no_price", "string_as_price"],
)
def test_clean_price(price, expected):
    """Tekst z ceną zwraca cenę w formacie int"""
    # Act
    result = clean_price(price)

    # Assert
    assert result == expected


@pytest.mark.parametrize(
    "street, expected",
    [
        ("ul. Kościuszki", "Kościuszki"),
        ("Pułaskiego", "Pułaskiego"),
        ("Belmondo ", "Belmondo"),
        (None, None),
    ],
    ids=[
        "street_with_prefix",
        "street_without_prefix",
        "street_with_space",
        "no_street",
    ],
)
def test_clean_street(street, expected):
    # Act
    result = clean_street(street)

    # Assert
    assert result == expected


def test_clean_offers():
    # Arrange
    base_offer = {
        "id": 1,
        "bk": "4Jd67",
        "tytul": "Fajowe mieszkanko kukirina okekel monsterki",
        "cena": "399\xa0999,99\xa0zł",
        "pokoje": "4 pokoje",
        "powierzchnia": "67 m²",
        "ulica": "ul. Okekela",
        "dzielnica": "Sigmowice",
        "miasto": "Katowice",
        "piętro": "3 piętro",
        "data_dodania": "2026-10-05",
    }

    expected_df = pd.DataFrame(
        [
            {
                "bk": "4Jd67",
                "tytul": "Fajowe mieszkanko kukirina okekel monsterki",
                "cena": 400000,
                "pokoje": 4,
                "powierzchnia": 67.0,
                "ulica": "Okekela",
                "dzielnica": "Sigmowice",
                "miasto": "Katowice",
                "piętro": 3,
            },
        ]
    )

    raw_df = pd.DataFrame(
        [
            base_offer,
            {**base_offer, "bk": "5JP42", "miasto": "Gliwice"},
            {**base_offer, "bk": "67ABC", "powierzchnia": "43-67 m²"},
            {**base_offer, "bk": "3QRW3", "pokoje": "6-7 pokoi"},
        ]
    )

    # Act
    cleansed_df = clean_offers(raw_df)

    # Assert
    pd.testing.assert_frame_equal(cleansed_df, expected_df)


def test_clean_floor_known_value_does_not_log(caplog):
    clean_floor("Brak danych")
    assert caplog.records == []
