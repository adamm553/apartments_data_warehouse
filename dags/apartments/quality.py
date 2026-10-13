import logging

logger = logging.getLogger(__name__)


def check_offer_volume(
    today: int, avg_7d: float | None, min_ratio: float = 0.5
) -> None:
    """Sanity check liczby ofert pobranych w danym dniu.

    Porównuje liczbę ofert z dnia runu (`today`) ze średnią dzienną liczbą ofert
    z 7 poprzednich dni (`avg_7d`). Chroni historię SCD2: przy awarii scrapera
    (np. kilkanaście ofert zamiast ~2000) snapshot uznałby brakujące oferty
    za zdjęte z rynku i je zamknął.

    Args:
        today: liczba ofert w bronze z dnia runu (`ds`).
        avg_7d: średnia dzienna liczba ofert z 7 dni przed `ds`; None, gdy brak historii.
        min_ratio: minimalny akceptowany stosunek `today / avg_7d` (domyślnie 0.5).
            Wynik dokładnie na progu jest akceptowany.

    Raises:
        ValueError: gdy `today < min_ratio * avg_7d`. Komunikat zawiera liczbę ofert,
            średnią i próg, bo trafia do alertu na Telegram.

    Przy braku historii (`avg_7d is None`, np. pierwsze dni projektu albo dłuższa
    przerwa) check jest pomijany z ostrzeżeniem w logu.
    """
    if avg_7d is None:
        logger.warning("Brak historii. Check zostaje pominięty.")
        return

    if today < min_ratio * avg_7d:
        raise ValueError(
            f"Sanity check: dziś {today} ofert, średnia z 7 dni {avg_7d:.0f} (próg {min_ratio:.0%}). Możliwa awaria scrapera"
        )

    logger.info(
        f"Dane są w porządku. Dzisiaj -> {today}, średnia z 7 dni -> {avg_7d:.0f}."
    )
