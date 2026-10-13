import pytest
from apartments.quality import check_offer_volume


@pytest.mark.parametrize(
    "today, avg_7d",
    [
        (1872, 1830),
        (915, 1830),
        (1872, None),
    ],
    ids=["normal_day", "exactly_at_threshold", "no_history"],
)
def test_check_offer_volume_passes(today, avg_7d):
    """Normalny dzień, wynik dokładnie na progu (50% średniej) i brak historii nie zatrzymują pipeline'u.

    Brak asercji jest celowy: test nie przejdzie, jeśli funkcja rzuci wyjątek.
    """
    check_offer_volume(today, avg_7d)


@pytest.mark.parametrize(
    "today, avg_7d",
    [(15, 1830), (0, 1830)],
    ids=["scraper_error", "no_offers"],
)
def test_check_offer_volume_raises(today, avg_7d):
    """Liczba ofert poniżej 50% średniej z 7 dni (np. awaria scrapera) rzuca ValueError.

    Komunikat musi zawierać dzisiejszą liczbę ofert, bo trafia do alertu na Telegram.
    """
    with pytest.raises(ValueError, match=str(today)):
        check_offer_volume(today, avg_7d)
