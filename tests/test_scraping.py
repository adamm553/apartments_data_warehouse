import logging

from apartments import scraping
from apartments.scraping import fetch_offers


class FakeResponse:
    """Udaje odpowiedź `requests.get`: ma tylko to, czego używa `fetch_offers`."""

    def __init__(self, html: str):
        self.content = html.encode()

    def raise_for_status(self) -> None:
        pass


def fake_otodom(monkeypatch, pages: list[str]) -> None:
    """Podmienia sieć i `time.sleep` w `scraping`: kolejne wywołania `requests.get`
    zwracają kolejne strony z `pages`, a `sleep` nic nie robi."""
    responses = iter(pages)

    def fake_get(url, **kwargs):
        return FakeResponse(next(responses))

    monkeypatch.setattr(scraping.requests, "get", fake_get)
    monkeypatch.setattr(scraping.time, "sleep", lambda seconds: None)


def offer_article(offer_id: str) -> str:
    """Minimalny <article> z linkiem do oferty, z którego `get_apartment_id` wyciągnie ID."""
    return f'<article><a href="/pl/oferta/mieszkanie-ID{offer_id}">x</a></article>'


def test_fetch_offers_warns_on_early_stop(monkeypatch, caplog):
    """Pusta strona już na początku (np. blokada) kończy scraping ostrzeżeniem z liczbami."""
    # Arrange
    fake_otodom(monkeypatch, ["<html></html>"])

    # Act
    htmls, offer_count = fetch_offers()

    # Assert
    assert htmls == []
    assert offer_count == 0
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "0 artykułów" in warnings[0]


def test_fetch_offers_normal_end_logs_info(monkeypatch, caplog):
    """Powtórzona strona po wystarczającej liczbie stron to normalny koniec wyników: bez ostzezenia."""
    # Arrange
    fake_otodom(monkeypatch, [offer_article("4abc"), offer_article("4abc")])
    monkeypatch.setattr(scraping, "MIN_EXPECTED_PAGES", 1)

    # Act
    _, offer_count = fetch_offers()

    # Assert
    assert offer_count == 1
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == []
