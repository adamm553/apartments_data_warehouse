import re
import logging


def clean_floor(text: str) -> int:
    """Czyści kolumnę z piętrem. Zwraca numer piętra, parter jako 0 albo brak piętra jako -1"""
    digits = re.sub(r"\D", "", text)

    if "parter" in text.lower():
        return 0
    if len(digits) == 0:
        logging.warning(f"Nieznany format piętra {text}. Przypisano wartość -1")
        return -1
    return int(digits)