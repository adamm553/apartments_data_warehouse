import pytest
from apartments.parsing import (
    get_listing_items,
    get_pagination,
    parse_listing_item,
    parse_listing_items,
    slim_listing_item,
)
from otodom_data import listing_item


def test_get_pagination_reads_pagination():
    # Arrange
    next_data_html = (
        "<html><body>"
        '<script id="__NEXT_DATA__" type="application/json">'
        '{"props": {"pageProps": {"data": {"searchAds": {"pagination": {"totalPages": 78}}}}}}'
        "</script>"
        "</body></html>"
    )

    # Act
    pagination = get_pagination(next_data_html)
    result = pagination["totalPages"]

    # Assert
    assert result == 78


def test_get_pagination_raises_value_error():
    # Arrange
    empty_data_html = "<html><body></body></html>"

    # Act & Assert
    with pytest.raises(ValueError):
        get_pagination(empty_data_html)


def test_parse_listing_item_maps_flat():
    """Mieszkanie z JSON-a daje słownik w formacie wiersza bronze: te same klucze w tej samej kolejności."""
    # Act
    result = parse_listing_item(listing_item(), "2026-10-20")

    # Assert
    assert result == {
        "ID": "4DjOC",
        "Tytuł": "Apartament 4 pok. 87 m², widok na park",
        "Cena": 1179000,
        "Pokoje": 4,
        "Powierzchnia": 87.34,
        "Ulica": "ul. Ceglana",
        "Dzielnica": "Brynów",
        "Miasto": "Katowice",
        "Piętro": 5,
        "Data dodania": "2026-10-20",
    }
    assert list(result.keys()) == [
        "ID",
        "Tytuł",
        "Cena",
        "Pokoje",
        "Powierzchnia",
        "Ulica",
        "Dzielnica",
        "Miasto",
        "Piętro",
        "Data dodania",
    ]


def test_parse_listing_item_missing_floor_as_brak_danych():
    """Brak piętra daje `Brak danych`, jak w dawnym parserze HTML. Liczba -1 w bronze zamieniłaby się w `clean_floor` na 1"""
    # Act
    result = parse_listing_item(listing_item(floor=None), "2026-10-20")

    # Assert
    assert result["Piętro"] == "Brak danych"


def test_parse_listing_item_skips_investment():
    """Item z wartością `estate = INVESTMENT` jest pomijany. Inwestycje nie są obsługiwane przez parsing."""
    # Act
    result = parse_listing_item(listing_item(estate="INVESTMENT"), "2026-10-20")

    # Assert
    assert result is None


def test_parse_listing_item_skips_offer_without_district():
    """Wartość bez dzielnicy zwraca None i jest pomijana."""
    # Act
    result = parse_listing_item(listing_item(district=None), "2026-10-20")

    # Assert
    assert result is None


def test_parse_listing_item_ground_returns_0():
    """Wartość `GROUND` w zmiennej piętro zwraca 0"""
    # Act
    result = parse_listing_item(listing_item(floor="GROUND"), "2026-10-20")

    # Assert
    assert result["Piętro"] == 0


def test_parse_listing_items_skips_investments_and_duplicates():
    """Lista z mieszkaniem, inwestycją i duplikatem zwraca jeden element"""
    # Arrange
    offers = [
        listing_item(),
        listing_item(estate="INVESTMENT"),
        listing_item(),
    ]

    # Act
    result = parse_listing_items(offers, "2026-10-20")

    # Assert
    assert len(result) == 1


def test_get_listing_items_returns_items_from_next_data():
    """Ogłoszenie to lista `items` z JSON-a __NEXT_DATA__ strona wyników."""
    # Arrange
    html = (
        '<html><body><script id="__NEXT_DATA__" type="application/json">'
        '{"props": {"pageProps": {"data": {"searchAds": {"items": [{"slug": "a-ID1"}, {"slug": "b-ID2"}]}}}}}'
        "</script></body></html>"
    )

    # Act
    result = get_listing_items(html)

    # Assert
    assert result == [{"slug": "a-ID1"}, {"slug": "b-ID2"}]


def test_get_listing_items_raises_without_next_data():
    """Strona bez __NEXT_DATA__ (np. captcha) to błąd strony, a nie pusta lista ofert."""
    with pytest.raises(ValueError, match="W stronie brakuje jsona"):
        get_listing_items("<html><body></body></html>")


def test_slim_listing_items_returns_slim_list():
    """Odchudzone ogłoszenie daje ten sam wynik parsowania co pełne."""
    # Arrange
    ds = "2026-10-22"
    item = listing_item()

    # Act
    slim = slim_listing_item(item)

    # Assert
    assert parse_listing_item(slim, ds) == parse_listing_item(item, ds)


def test_slim_listing_item_drops_unused_fields():
    """Odchudzone ogłoszenie usuwa niepotrzebne klucze."""
    # Arrange
    item = {**listing_item(), "images": ["xd.jpg"]}

    # Act
    slim = slim_listing_item(item)

    # Assert
    assert "images" not in slim
