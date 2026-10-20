import pytest
from apartments.parsing import (
    count_listing_items,
    get_apartment_id,
    get_apartment_ids,
    get_listing_items,
    get_pagination,
    parse_listing_item,
    parse_listing_items,
    parse_offer,
    parse_offers,
)
from bs4 import BeautifulSoup, Tag

# Przykładowa oferta z wszystkimi polami, które wyciąga parse_offer.
# Cena za m² ("zł/m²") jest celowo dodana: parse_offer nie może jej pomylić z powierzchnią.
OFFER_HTML = (
    "<article>"
    '<a href="/pl/oferta/mieszkanie-4-pok-katowice-ID4DjOC">'
    '<p data-cy="listing-item-title">Apartament 4 pok. 87 m², widok na park</p>'
    "</a>"
    '<span data-sentry-element="MainPrice">1\xa0179\xa0000\xa0zł</span>'
    "<span>13\xa0500 zł/m²</span>"
    '<p data-sentry-component="Address">ul. Ceglana, Brynów, Katowice, śląskie</p>'
    "<span>4 pokoje</span>"
    "<span>87.34 m²</span>"
    "<span>5 piętro</span>"
    "</article>"
)


def listing_item(
    offer_id: str = "4DjOC",
    estate: str = "FLAT",
    title: str | None = "Apartament 4 pok. 87 m², widok na park",
    price: float | None = 1179000,
    rooms: str | None = "FOUR",
    area: float | None = 87.34,
    floor: str | None = "FIFTH",
    street: str | None = "ul. Ceglana",
    district: str | None = "Brynów",
    city: str | None = "Katowice",
) -> dict:
    """Jedno ogłoszenie z `__NEXT_DATA__` w kształcie jak w prawdziwej odpowiedzi Otodom.

    Wartość `None` odtwarza brak danych tak, jak wysyła go Otodom: `street=None` daje
    `address.street = None`, `price=None` daje `totalPrice = None`, a `district=None`
    lub `city=None` usuwa dany poziom z `reverseGeocoding.locations`.
    """
    locations = [{"locationLevel": "voivodeship", "name": "śląskie"}]
    if city is not None:
        locations.append({"locationLevel": "city_or_village", "name": city})
    if district is not None:
        locations.append({"locationLevel": "district", "name": district})
    return {
        "slug": f"mieszkanie-4-pok-katowice-ID{offer_id}",
        "estate": estate,
        "title": title,
        "totalPrice": {"value": price, "currency": "PLN"}
        if price is not None
        else None,
        "roomsNumber": rooms,
        "areaInSquareMeters": area,
        "floorNumber": floor,
        "location": {
            "address": {
                "street": {"name": street, "number": None}
                if street is not None
                else None,
                "city": None,
                "province": None,
            },
            "reverseGeocoding": {"locations": locations},
        },
    }


def make_article(html: str) -> Tag:
    return BeautifulSoup(html, "html.parser").find("article")


def make_articles(html: str) -> list[Tag]:
    return BeautifulSoup(html, "html.parser").find_all("article")


@pytest.mark.parametrize(
    "html, expected",
    [
        ('<article><a href="/pl/oferta/mieszkanie-ID4abc">x</a></article>', "4abc"),
        ('<article><a href="/pl/oferta/mieszkanie">x</a></article>', None),
        ("<article>brak linku</article>", None),
        ('<article><a href="/pl/oferta/mieszkanie-ID">x</a></article>', None),
    ],
    ids=["with_id", "link_without_id", "no_link", "empty_id"],
)
def test_get_apartment_id(html, expected):
    """Test linków"""
    # Arrange
    article = make_article(html)

    # Act
    result = get_apartment_id(article)

    # Assert
    assert result == expected


def test_get_apartment_ids_returns_unique_ids():
    """Duplikaty i artykuły bez ID dają zbiór unikalnych ID"""
    # Arrange
    html = (
        '<article><a href="/pl/oferta/mieszkanie-ID4abc">x</a></article>'
        '<article><a href="/pl/oferta/mieszkanie-ID4abc">x</a></article>'
        '<article><a href="/pl/oferta/mieszkanie-ID4abd">x</a></article>'
        '<article><a href="/pl/oferta/mieszkanie">x</a></article>'
    )
    articles = make_articles(html)

    # Act
    results = get_apartment_ids(articles)

    # Assert
    assert results == {"4abc", "4abd"}


def test_parse_offer_returns_all_fields():
    """Sprawdzanie poprawnego przypadku, gdzie ofertę da się sparsować"""
    # Arrange
    ds = "2026-10-04"
    expected = {
        "ID": "4DjOC",
        "Tytuł": "Apartament 4 pok. 87 m², widok na park",
        "Cena": "1\xa0179\xa0000\xa0zł",
        "Pokoje": "4 pokoje",
        "Powierzchnia": "87.34 m²",
        "Ulica": "ul. Ceglana",
        "Dzielnica": "Brynów",
        "Miasto": "Katowice",
        "Piętro": "5 piętro",
        "Data dodania": ds,
    }

    # Act
    result = parse_offer(OFFER_HTML, ds)

    # Assert
    assert result == expected


@pytest.mark.parametrize(
    "html",
    [
        OFFER_HTML.replace("-ID4DjOC", ""),
        OFFER_HTML.replace("ul. Ceglana, Brynów, Katowice, śląskie", "ul. Ceglana"),
        OFFER_HTML.replace(
            '<p data-sentry-component="Address">ul. Ceglana, Brynów, Katowice, śląskie</p>',
            "",
        ),
    ],
    ids=["no_id", "short_address", "no_address"],
)
def test_parse_offer_returns_none(html):
    """Oferty bez ID i bez adresu są pomijane"""
    # Arrange
    ds = "2026-10-04"

    # Act
    result = parse_offer(html, ds)

    # Assert
    assert result is None


@pytest.mark.parametrize(
    "html, field, expected",
    [
        (
            OFFER_HTML.replace(
                '<span data-sentry-element="MainPrice">1\xa0179\xa0000\xa0zł</span>', ""
            ),
            "Cena",
            None,
        ),
        (OFFER_HTML.replace("ul. Ceglana, ", ""), "Ulica", None),
        (OFFER_HTML.replace("5 piętro", "Parter"), "Piętro", "Parter"),
        (OFFER_HTML.replace("<span>5 piętro</span>", ""), "Piętro", "Brak danych"),
    ],
    ids=["no_price", "no_street", "ground_floor", "no_floor"],
)
def test_parse_offer_uses_default_for_missing_field(html, field, expected):
    """Oferty bez ceny, ulicy, ze złym piętrem i z brakiem piętra dostają wartość domyślną"""
    # Arrange
    ds = "2026-10-04"

    # Act
    result = parse_offer(html, ds)

    # Assert
    assert result[field] == expected


def test_parse_offers_skips_duplicates_and_invalid():
    """Duplikaty i oferty bez ID są pomijane, a kolejność zostaje zachowana"""
    # Arrange
    ds = "2026-10-05"
    htmls = [
        OFFER_HTML,
        OFFER_HTML,
        OFFER_HTML.replace("-ID4DjOC", "-ID9xyz"),
        OFFER_HTML.replace("-ID4DjOC", ""),
    ]
    # Act
    result = parse_offers(htmls, ds)

    # Assert
    ids = [offer["ID"] for offer in result]
    assert ids == ["4DjOC", "9xyz"]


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


def test_count_listing_items_counts_json_items():
    """Liczba ogłoszeń pochodzi z listy `items` w __NEXT_DATA__."""
    # Arrange
    html = (
        '<html><body><script id="__NEXT_DATA__" type="application/json">'
        '{"props": {"pageProps": {"data": {"searchAds": {"items": [{}, {}, {}]}}}}}'
        "</script></body></html>"
    )

    # Act
    result = count_listing_items(html)

    # Assert
    assert result == 3


def test_count_listing_items_json_without_tag_returns_none():
    """Brak __NEXT_DATA__ to tylko informacja diagnostyczna: None, a nie wyjątek."""
    # Act
    result = count_listing_items("<html><body></body></html>")

    # Assert
    assert result is None


def test_parse_listing_item_maps_flat():
    """Mieszkanie z JSON-a daje słownik w formacie parse_offer: te same klucze w tej samej kolejności."""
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
    """Brak piętra daje `Brak danych`, podobnie jak w parse_offer. Liczba -1 w bronze zamieniłaby się w `clean_floor` na 1"""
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
