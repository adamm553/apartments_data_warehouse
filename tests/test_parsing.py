import pytest
from bs4 import BeautifulSoup, Tag

from apartments.parsing import get_apartment_id, get_apartment_ids


def make_article(html: str) -> Tag:
    return BeautifulSoup(html, "html.parser").find("article")


def make_articles(html: str) -> list[Tag]:
    return BeautifulSoup(html, "html.parser").find_all("article")
     

def test_get_apartment_id_returns_id_from_link():
    """Link zawierający '-ID<id>' zwraca samo ID."""
    # Arrange
    html = '<article><a href="/pl/oferta/mieszkanie-ID4abc">x</a></article>'
    article = make_article(html)

    # Act
    result = get_apartment_id(article)

    # Assert
    assert result == "4abc"


def test_get_apartment_id_returns_none_for_link_without_id():
    """Link niezawierający '-ID<id>' zwraca None"""
    # Arrange
    html = '<article><a href="/pl/oferta/mieszkanie">x</a></article>'
    article = make_article(html)

    # Act
    result = get_apartment_id(article)

    # Assert
    assert result is None


def test_get_apartment_id_returns_none_for_article_without_link():
    """Artykuł niezawierający <a> zwraca None"""
    # Arrange
    html = '<article>brak linku</article>'
    article = make_article(html)

    # Act
    result = get_apartment_id(article)

    # Assert
    assert result is None


def test_get_apartment_ids_returns_unique_ids():
    """Duplikaty i artykuły bez ID dają zbiór unikalnych ID”"""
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