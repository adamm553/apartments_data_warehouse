import re
import logging
import pandas as pd


def clean_floor(text: str | None) -> int | None:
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


def clean_rooms(text: str | None) -> int | None:
    """Czyści wartość z ilością pokoi. Zwraca ilość pokoi albo None jeśli brakuje liczby"""
    if text is None:
        return None
    digits = re.sub(r"\D", "", text)

    if not digits:
        logging.warning(f"Nieznana wartość pokoi {text}. Przypisano wartość None")
        return None
    return int(digits)


def clean_area(text: str | None) -> float | None:
    """Czyści wartość z powierzchnią. Zwraca wartość float, jeśli jest liczba, a w przeciwnym razie zwraca None"""
    if text is None:
        return None
    digits = re.sub(r"[^\d.]+", "", text.replace(",", "."))

    if not digits:
        logging.warning(f"Nieznana wartość powierzchni {text}. Przypisano wartość None")
        return None
    return float(digits)


def clean_price(text: str | None) -> int | None:
    """Czyści wartość z ceną. Zwraca wartość int, jeśli jest liczba, w przeciwnym razie None"""
    if text is None:
        return None
    digits = re.sub(r"[^\d.]+", "", text.replace(",", "."))

    if not digits:
        logging.warning(f"Nieznana wartość ceny {text}. Przypisano wartość None")
        return None
    price = float(digits)
    return int(round(price))


def clean_street(text: str | None) -> str | None:
    """Czyści wartość z ulicą. Usuwa prefix (jeśli istnieje) i zwraca string jeśli jest wartość. Jeśli nie ma to zwraca None"""
    if text is None:
        return None
    street = text.strip().removeprefix("ul.").strip()

    return street


def clean_offers(df: pd.DataFrame) -> pd.DataFrame:
    """Przyjmuje surowy dataframe z mieszkaniami z Katowic, czyści go przy pomocy funkcji pomocninczych (clean_floor, clean_rooms, clean_area, clean_price, clean_street), usuwa wiersze, gdzie powierzchnia albo pokoje zawierają "-" i zwraca nowy dataframe"""
    ...