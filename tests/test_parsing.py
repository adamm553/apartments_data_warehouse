import pytest
from bs4 import BeautifulSoup

from apartments.parsing import get_apartment_id


def test_get_apartment_id_returns_id_from_link():
    """Link zawierający '-ID<id>' zwraca samo ID."""
    # Arrange
    html = '<article><a href="/pl/oferta/mieszkanie-ID4abc">x</a></article>'
    article = BeautifulSoup(html, "html.parser").find("article")

    # Act
    result = get_apartment_id(article)

    # Assert
    assert result == "4abc"
