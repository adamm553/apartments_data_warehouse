import json

import pytest
from apartments import scraping
from apartments.scraping import build_session, fetch_offers


class FakeResponse:
    """Udaje odpowiedź HTTP: ma tylko to, czego używa `fetch_offers`."""

    def __init__(self, html: str):
        self.text = html
        self.content = html.encode()

    def raise_for_status(self) -> None:
        pass


class FakeSession:
    """Udaje `requests.Session`: kolejne wywołania `get` zwracają kolejne strony z `pages`."""

    def __init__(self, pages: list[str]):
        self.responses = iter(pages)

    def get(self, url, **kwargs) -> FakeResponse:
        return FakeResponse(next(self.responses))


def fake_otodom(monkeypatch, pages: list[str]) -> FakeSession:
    """Zwraca fałszywą sesję z podanymi stronami i wyłącza `time.sleep` w `scraping`.

    Blokuje też `build_session`: jeśli test zapomni podać sesję do `fetch_offers`,
    padnie od razu, zamiast po cichu łączyć się z prawdziwym Otodom.
    """

    def no_real_session():
        raise AssertionError("Test próbował utworzyć prawdziwą sesję HTTP")

    monkeypatch.setattr(scraping, "build_session", no_real_session)
    monkeypatch.setattr(scraping.time, "sleep", lambda seconds: None)
    return FakeSession(pages)


def offer_article(offer_id: str) -> str:
    """Minimalny <article> z linkiem do oferty, z którego `get_apartment_id` wyciągnie ID."""
    return f'<article><a href="/pl/oferta/mieszkanie-ID{offer_id}">x</a></article>'


def results_page(
    offer_ids: list[str], total_pages: int, json_items: int | None = None
) -> str:
    """Strona wyników jak z Otodom: `__NEXT_DATA__` (liczba stron + ogłoszenia) i <article> na każdą ofertę.

    `json_items` to liczba ogłoszeń w JSON-ie; domyślnie tyle, ile `offer_ids`. Inna wartość
    symuluje stronę, na której HTML i JSON się różnią (np. 1 <article>, ale 72 ogłoszenia w JSON-ie).
    """
    if json_items is None:
        json_items = len(offer_ids)
    search_ads = {
        "pagination": {"totalPages": total_pages},
        "items": [{"slug": f"oferta-ID{i}"} for i in range(json_items)],
    }
    data = {"props": {"pageProps": {"data": {"searchAds": search_ads}}}}
    next_data = f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(data)}</script>'
    articles = "".join(offer_article(offer_id) for offer_id in offer_ids)
    return f"<html><body>{next_data}{articles}</body></html>"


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
    monkeypatch.setattr(scraping, "MIN_ARTICLES_PER_PAGE", 1)
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=3),
            results_page(["b1", "b2"], total_pages=3),
            results_page(["c1"], total_pages=3),
        ],
    )

    # Act
    htmls, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 5
    assert len(htmls) == 5


def test_fetch_offers_retries_thin_page(monkeypatch):
    """Chuda strona (nie ostatnia) jest pobierana ponownie; pełna odpowiedź przy ponowieniu wystarcza."""
    # Arrange
    monkeypatch.setattr(scraping, "MIN_ARTICLES_PER_PAGE", 2)
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=3),
            results_page(["b1"], total_pages=3),
            results_page(["b1", "b2"], total_pages=3),
            results_page(["c1"], total_pages=3),
        ],
    )

    # Act
    _, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 5


def test_fetch_offers_raises_when_page_stays_thin(monkeypatch):
    """Chuda strona także po wszystkich ponowieniach przerywa scraping, zamiast pominąć oferty."""
    # Arrange
    monkeypatch.setattr(scraping, "MIN_ARTICLES_PER_PAGE", 2)
    monkeypatch.setattr(scraping, "THIN_PAGE_RETRIES", 2)
    thin = results_page(["x1"], total_pages=3)
    session = fake_otodom(
        monkeypatch, [results_page(["a1", "a2"], total_pages=3)] + [thin] * 3
    )

    # Act & Assert
    with pytest.raises(ValueError, match="numer strony"):
        fetch_offers(session=session)


def test_fetch_offers_thin_page_waning_shows_json_items(monkeypatch, caplog):
    """Warning chudej strony podaje też liczbę ogłoszeń w __NEXT_DATA__ (diagnoza: HTML vs JSON)."""
    # Arrange
    monkeypatch.setattr(scraping, "MIN_ARTICLES_PER_PAGE", 2)
    session = fake_otodom(
        monkeypatch,
        [
            results_page(["a1", "a2"], total_pages=3),
            results_page(["b1"], total_pages=3, json_items=72),
            results_page(["b1", "b2"], total_pages=3),
            results_page(["c1"], total_pages=3),
        ],
    )

    # Act
    fetch_offers(session=session)

    # Assert
    assert "ogłoszeń w __NEXT_DATA__: 72" in caplog.text
