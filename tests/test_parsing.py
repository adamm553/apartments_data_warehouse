import pytest
from apartments.parsing import (
    count_listing_items,
    get_apartment_id,
    get_apartment_ids,
    get_pagination,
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
