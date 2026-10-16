import logging

from apartments import scraping
from apartments.scraping import build_session, fetch_offers


class FakeResponse:
    """Udaje odpowiedź HTTP: ma tylko to, czego używa `fetch_offers`."""

    def __init__(self, html: str):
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


def test_fetch_offers_warns_on_early_stop(monkeypatch, caplog):
    """Pusta strona już na początku (np. blokada) kończy scraping ostrzeżeniem z liczbami."""
    # Arrange
    session = fake_otodom(monkeypatch, ["<html></html>"])

    # Act
    htmls, offer_count = fetch_offers(session=session)

    # Assert
    assert htmls == []
    assert offer_count == 0
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "0 artykułów" in warnings[0]


def test_fetch_offers_normal_end_logs_info(monkeypatch, caplog):
    """Powtórzona strona po wystarczającej liczbie stron to normalny koniec wyników: bez ostzezenia."""
    # Arrange
    session = fake_otodom(monkeypatch, [offer_article("4abc"), offer_article("4abc")])
    monkeypatch.setattr(scraping, "MIN_EXPECTED_PAGES", 1)

    # Act
    _, offer_count = fetch_offers(session=session)

    # Assert
    assert offer_count == 1
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == []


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
