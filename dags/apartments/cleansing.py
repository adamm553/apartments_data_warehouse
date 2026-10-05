import re
import logging


def clean_floor(text: str) -> int | None:
    """Czyści wartość z piętrem. Zwraca numer piętra, parter jako 0 albo brak piętra jako -1"""
    if text is None:
        return None
    digits = re.sub(r"\D", "", text)

    if "parter" in text.lower():
        return 0
    if not digits:
        logging.warning(f"Nieznany format piętra {text}. Przypisano wartość -1")
        return -1
    return int(digits)


def clean_rooms(text: str) -> int | None:
    """Czyści wartość z ilością pokoi. Zwraca ilość pokoi albo None jeśli brakuje liczby"""
    if text is None:
        return None
    digits = re.sub(r"\D", "", text)

    if not digits:
        logging.warning(f"Brak ilości pokoi w {text}")
        return None
    return int(digits)


def clean_area(text: str) -> float | None:
    """Czyści wartość z powierzchnią. Zwraca wartość float, jeśli jest liczba, a w przeciwnym razie zwraca None"""
    if text is None:
        return None
    digits = re.sub(r"[^\d.]+", "", text.replace(",", "."))

    if not digits:
        logging.warning(f"Brak powierzchni w {text}")
        return 0
    return float(digits)