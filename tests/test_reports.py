from apartments.reports import format_price_drops, format_recommendations

DROP = {
    "bk": "4uo9p",
    "dzielnica": "Brynów",
    "poprzednia_cena": 650000.0,
    "cena": 615000.0,
    "roznica_cen_procentowo": -5.38,
}

RECOMMENDATION_OFFER = {
    "bk": "4zVq6",
    "tytul": "Atrakcyjne Mieszkanie na Sprzedaż w dzielnicy willowej Ochojec!",
    "cena": 350000,
    "powierzchnia": 42.6,
    "miasto": "Katowice",
    "dzielnica": "Ligota-Panewniki",
    "pierwsza_data_dodania": "2026-11-16",
}


def test_format_price_drops_lists_drop_with_prices_and_link():
    """Obniżka pokazuje dzielnicę, starą i nową cenę, procent oraz link do oferty."""
    # Act
    result = format_price_drops("2026-10-26", [DROP], "Katowice")

    # Assert
    assert result == (
        "Obniżki cen z dnia 2026-10-26 dla miasta Katowice:\n"
        "Brynów: 650 000 -> 615 000 zł (-5.4%) https://www.otodom.pl/pl/oferta/ID4uo9p"
    )


def test_format_price_drops_two_offers_return_two_notifications():
    """Dwie oferty z obniżką ceny zwracają dwa powiadomienia."""
    # Arrange
    drop2 = {**DROP, "dzielnica": "Bogucice", "bk": "4jp67"}

    # Act
    result = format_price_drops("2026-10-26", [DROP, drop2], "Katowice")

    # Assert
    assert result == (
        "Obniżki cen z dnia 2026-10-26 dla miasta Katowice:\n"
        "Brynów: 650 000 -> 615 000 zł (-5.4%) https://www.otodom.pl/pl/oferta/ID4uo9p\n"
        "Bogucice: 650 000 -> 615 000 zł (-5.4%) https://www.otodom.pl/pl/oferta/ID4jp67"
    )


def test_format_price_drops_empty_list_no_offers():
    # Act
    result = format_price_drops("2026-10-26", [], "Katowice")

    # Assert
    assert result == "Brak obniżek z dnia 2026-10-26 dla miasta Katowice"


def test_format_recommendations_empty_list_no_offers():
    """Pusta lista zwraca informację o braku polecanych ofert."""
    # Act
    result = format_recommendations("2026-11-16", [], "Katowice")

    # Assert
    assert result == "Brak polecanych ofert z dnia 2026-11-16 dla miasta Katowice"


def test_format_recommendations_offer_returns_link():
    """Jedna oferta zwraca jeden link."""
    # Act
    result = format_recommendations("2026-11-16", [RECOMMENDATION_OFFER], "Katowice")

    # Assert
    assert result == (
        "Polecane oferty z dnia 2026-11-16 dla miasta Katowice:\n"
        "Ligota-Panewniki -> https://www.otodom.pl/pl/oferta/ID4zVq6"
    )


def test_format_recommendations_lists_offers_with_links():
    """Wiele ofert zwraca wiele linków do ofert."""
    # Arrange
    druga = {**RECOMMENDATION_OFFER, "bk": "4abc1", "dzielnica": "Koszutka"}

    # Act
    result = format_recommendations(
        "2026-11-16", [RECOMMENDATION_OFFER, druga], "Katowice"
    )

    # Assert
    assert result == (
        "Polecane oferty z dnia 2026-11-16 dla miasta Katowice:\n"
        "Ligota-Panewniki -> https://www.otodom.pl/pl/oferta/ID4zVq6\n"
        "Koszutka -> https://www.otodom.pl/pl/oferta/ID4abc1"
    )
