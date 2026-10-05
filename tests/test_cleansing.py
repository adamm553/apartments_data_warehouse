import pytest
from apartments.cleansing import clean_floor


@pytest.mark.parametrize(
    "floor, expected",
    [
        ("parter", 0),
        ("Parter", 0),
        ("Brak danych", -1),
        ("3 piętro", 3),
        ("10+ piętro", 10),
        ("suterena", -1),
    ],
    ids=["parter", "parter_upper", "no_data", "3rd_floor", "10_plus_floor", "no_digits"],
)
def test_clean_floor(floor, expected):
    """Tekst piętra z Otodom zamieniamy na liczbę (parter = 0, 3 piętro = 3)"""
    # Arrange
    

    # Act
    result = clean_floor(floor)

    # Assert
    assert result == expected
