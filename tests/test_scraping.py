import json

import pytest
from apartments import scraping
from apartments.scraping import build_session, fetch_offers
from otodom_data import listing_item


class FakeResponse:
    """Udaje odpowiedź HTTP: ma tylko to, czego używa `fetch_offers`."""

    def __init__(self, html: str):
        self.text = html

    def raise_for_status(self) -> None:
        pass


class FakeSession:
    """Udaje `requests.Session`: kolejne wywołania `get` zwracają kolejne strony z `pages`."""

    def __init__(self, pages: list[str]):
        self.responses = iter(pages)
        self.urls: list[str] = []

    def get(self, url, **kwargs) -> FakeResponse:
        self.urls.append(url)
        return FakeResponse(next(self.responses))


def fake_otodom(monkeypatch, pages: list[str]) -> FakeSession:
    """Zwraca fałszywą sesję z podanymi stronami i wyłącza `time.sleep` w `scraping`.

    Blokuje też `build_session`: jeśli test zapomni podać sesję do `fetch_offers`,
    padnie od razu, zamiast po cichu łączyć się z prawdziwym Otodom.
    Ustawia `CITIES` na jedno miasto, żeby test nie zależał od konfiguracji
    produkcyjnej; test kilku miast nadpisuje to PO wywołaniu helpera.
    """

    def no_real_session():
        raise AssertionError("Test próbował utworzyć prawdziwą sesję HTTP")

    monkeypatch.setattr(scraping, "build_session", no_real_session)
    monkeypatch.setattr(scraping.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(scraping, "CITIES", {"katowice": "Katowice"})
    return FakeSession(pages)


def results_page(
    offer_ids: list[str], total_pages: int, investment_ids: list[str] | None = None
) -> str:
    """Strona wyników jak z Otodom: HTML z JSON-em `__NEXT_DATA__` (paginacja + ogłoszenia).

    Ogłoszenia to pełne mieszkania z `listing_item` (ID z `offer_ids`) oraz opcjonalnie
    inwestycje (`investment_ids`, `estate = INVESTMENT`), które scraper zbiera, a parser pomija.
    """
    items = [listing_item(offer_id=offer_id) for offer_id in offer_ids]
    items += [
        listing_item(offer_id=offer_id, estate="INVESTMENT")
        for offer_id in investment_ids or []
    ]
    search_ads = {"pagination": {"totalPages": total_pages}, "items": items}
    data = {"props": {"pageProps": {"data": {"searchAds": search_ads}}}}
    next_data = (
        '<script id="__NEXT_DATA__" type="application/json">'
        f"{json.dumps(data)}</script>"
    )
    return f"<html><body>{next_data}</body></html>"


def test_build_session_retries_config():
    """Sesja ponawia żądania przy timeoutach i błędach 429/5xx, ale nie przy 403."""
    # Arrange + Act
    retries = build_session().adapters["https://"].max_retries
    backoff_factor = retries.backoff_factor
    status_forcelist = retries.status_forcelist

    # Assert
    assert retries.total == 3
    assert backoff_factor == 2
    assert 429 in status_forcelist
    assert 403 not in status_forcelist


def test_fetch_offers_fetches_all_pages(monkeypatch):
    """Scrapper pobiera dokładnie tyle stron, ile podaje `totalPages` z pierwszej strony."""
    # Arrange
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=3),
            results_page(["b1", "b2"], total_pages=3),
            results_page(["c1"], total_pages=3),
        ],
    )

    # Act
    items, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 5
    assert {item["slug"].split("-ID")[-1] for item in items} == {
        "a1",
        "a2",
        "b1",
        "b2",
        "c1",
    }


def test_fetch_offers_accepts_small_page(monkeypatch):
    """Chuda strona w środku jest przyjęta, zwraca wartości i scraper idzie dalej."""

    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=3),
            results_page(["b1"], total_pages=3),
            results_page(["c1", "c2"], total_pages=3),
        ],
    )

    # Act
    _, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 5


def test_fetch_offers_page_without_next_data_raises(monkeypatch):
    """Strona bez __NEXT_DATA__ zwraca ValueError."""
    # Arrange
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=3),
            "<html><body>Captcha</body></html>",
        ],
    )

    # Act & Assert
    with pytest.raises(ValueError, match="nie ma __NEXT_DATA__"):
        fetch_offers(session=session)


def test_fetch_offers_skips_investment(monkeypatch):
    """Oferta inwestycji jest pomijana"""
    # Arrange
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1"], total_pages=1, investment_ids=["i1"]),
        ],
    )

    # Act
    items, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 1
    assert len(items) == 2


def test_fetch_offers_duplicate_skipped(monkeypatch):
    """Duplikat oferty jest pomijany"""
    # Arrange
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1"], total_pages=2),
            results_page(["a1"], total_pages=2),
        ],
    )

    # Act
    items, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 1
    assert {item["slug"].split("-ID")[-1] for item in items} == {"a1"}


def test_fetch_page_uses_city_in_url(monkeypatch):
    """URL tworzy się dla każdego miasta z listy"""
    session = fake_otodom(monkeypatch, ["<html></html>"])
    scraping.fetch_page(session, 2, "sosnowiec")
    assert session.urls == [
        "https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/slaskie/sosnowiec/sosnowiec/sosnowiec?limit=72&page=2"
    ]


def test_fetch_offers_two_cities(monkeypatch):
    """Scraper pobiera wszystkie strony każdego miasta z `CITIES`; oferta z dwóch miast liczy się raz."""
    # Arrange
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=2),
            results_page(["a3"], total_pages=2),
            results_page(["s1", "a2"], total_pages=1),
        ],
    )
    # Podmieniamy CITIES tam, gdzie jest UŻYWANE (scraping), a nie tam, gdzie zdefiniowane (config).
    # PO helperze: fake_otodom ustawia jedno miasto, a ostatni setattr wygrywa.
    monkeypatch.setattr(
        scraping, "CITIES", {"katowice": "Katowice", "sosnowiec": "Sosnowiec"}
    )
    # Act
    items, offer_counts = fetch_offers(session=session)

    # Assert
    assert len(items) == 5
    assert offer_counts == 4
    assert len(session.urls) == 3
    assert session.urls[0].endswith(
        "slaskie/katowice/katowice/katowice?limit=72&page=1"
    )
    assert session.urls[1].endswith(
        "slaskie/katowice/katowice/katowice?limit=72&page=2"
    )
    assert session.urls[2].endswith(
        "slaskie/sosnowiec/sosnowiec/sosnowiec?limit=72&page=1"
    )
