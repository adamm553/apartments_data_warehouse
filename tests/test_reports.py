from apartments.reports import format_price_drops

DROP = {
    "bk": "4uo9p",
    "dzielnica": "Brynów",
    "poprzednia_cena": 650000.0,
    "cena": 615000.0,
    "roznica_cen_procentowo": -5.38,
}


def test_format_price_drops_lists_drop_with_prices_and_link():
    """Obniżka pokazuje dzielnicę, starą i nową cenę, procent oraz link do oferty."""
    # Act
    result = format_price_drops("2026-10-26", [DROP])

    # Assert
    assert result == (
        "Obniżki cen z dnia 2026-10-26:\n"
        "Brynów: 650 000 -> 615 000 zł (-5.4%) https://www.otodom.pl/pl/oferta/ID4uo9p"
    )


def test_format_price_drops_two_offers_return_two_notifications():
    """Dwie oferty z obniżką ceny zwracają dwa powiadomienia."""
    # Arrange
    drop2 = {**DROP, "dzielnica": "Bogucice", "bk": "4jp67"}

    # Act
    result = format_price_drops("2026-10-26", [DROP, drop2])

    # Assert
    assert result == (
        "Obniżki cen z dnia 2026-10-26:\n"
        "Brynów: 650 000 -> 615 000 zł (-5.4%) https://www.otodom.pl/pl/oferta/ID4uo9p\n"
        "Bogucice: 650 000 -> 615 000 zł (-5.4%) https://www.otodom.pl/pl/oferta/ID4jp67"
    )


def test_format_price_drops_empty_list_no_offers():
    # Act
    result = format_price_drops("2026-10-26", [])

    # Assert
    assert result == "Brak obniżek dnia 2026-10-26"
