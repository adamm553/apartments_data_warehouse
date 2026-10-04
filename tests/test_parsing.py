import pytest
from bs4 import BeautifulSoup, Tag

from apartments.parsing import get_apartment_id, get_apartment_ids


def make_article(html: str) -> Tag:
    return BeautifulSoup(html, "html.parser").find("article")


def make_articles(html: str) -> list[Tag]:
    return BeautifulSoup(html, "html.parser").find_all("article")


@pytest.mark.parametrize(
    "html, expected",
    [
        ('<article><a href="/pl/oferta/mieszkanie-ID4abc">x</a></article>', "4abc"),
        ('<article><a href="/pl/oferta/mieszkanie">x</a></article>', None),
        ('<article>brak linku</article>', None),
    ],
    ids=["with_id", "link_without_id", "no_link"]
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