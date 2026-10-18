import json
import logging

from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

FLOOR_MAPING = {
    "GROUND": 0,
    "FIRST": 1,
    "SECOND": 2,
    "THIRD": 3,
    "FOURTH": 4,
    "FIFTH": 5,
    "SIXTH": 6,
    "SEVENTH": 7,
    "EIGHTH": 8,
    "NINTH": 9,
    "TENTH": 10,
    "ABOVE_TENTH": 10,
}

ROOM_MAPING = {
    "ONE": 1,
    "TWO": 2,
    "THREE": 3,
    "FOUR": 4,
    "FIVE": 5,
    "SIX": 6,
    "SEVEN": 7,
    "EIGHT": 8,
    "NINE": 9,
    "TEN": 10,
}


def get_apartment_id(article) -> str | None:
    link_tag = article.find("a")
    if not link_tag:
        return None
    href = link_tag.get("href", "")
    if "-ID" in href:
        apartment_id = href.split("-ID")[-1]
        if apartment_id:
            return apartment_id
    return None


def get_apartment_ids(articles) -> set[str]:
    ids = set()
    for article in articles:
        apartment_id = get_apartment_id(article)
        if apartment_id:
            ids.add(apartment_id)
    return ids


def parse_offer(html: str, ds: str) -> dict | None:
    """Parsuje HTML jednej oferty do słownika. Zwraca None, gdy oferta nie ma ID albo ma niepełny adres."""
    soup = BeautifulSoup(html, "html.parser")

    bk = get_apartment_id(soup)
    if bk is None:
        return None

    cena = None
    pokoje = None
    powierzchnia = None
    tytul = None
    roz_adres = []

    price_span = soup.find("span", attrs={"data-sentry-element": "MainPrice"})
    if price_span:
        cena = price_span.get_text(strip=True)

    rooms = soup.find("span", string=lambda t: t and "pok" in t)
    if rooms:
        pokoje = rooms.get_text(strip=True)

    area = soup.find("span", string=lambda t: t and "m²" in t and "zł" not in t)
    if area:
        powierzchnia = area.get_text(strip=True)

    address = soup.find("p", attrs={"data-sentry-component": "Address"})
    if address:
        adres = address.get_text(strip=True)
        roz_adres = [part.strip() for part in adres.split(",")]

    if len(roz_adres) < 3:
        logger.warning(f"Pomijam ofertę {bk}: niepełny adres {roz_adres}")
        return None

    if len(roz_adres) == 4:
        ulica = roz_adres[-4]
    else:
        ulica = None

    floor_tag = soup.find("span", string=lambda t: t and "piętro" in t)

    if floor_tag:
        pietro = floor_tag.get_text(strip=True)
    else:
        parter_tag = soup.find("span", string=lambda t: t and "parter" in t.lower())
        pietro = parter_tag.get_text(strip=True) if parter_tag else "Brak danych"

    title_tag = soup.find("p", attrs={"data-cy": "listing-item-title"})
    if title_tag:
        tytul = title_tag.get_text(strip=True)

    return {
        "ID": bk,
        "Tytuł": tytul,
        "Cena": cena,
        "Pokoje": pokoje,
        "Powierzchnia": powierzchnia,
        "Ulica": ulica,
        "Dzielnica": roz_adres[-3],
        "Miasto": roz_adres[-2],
        "Piętro": pietro,
        "Data dodania": ds,
    }


def parse_offers(htmls: list[str], ds: str) -> list[dict]:
    """Parsuje HTML wielu ofert do listy słowników. Duplikaty są pomijane. Zwraca pustą listę, gdy nie ma żadnych wartości."""
    offers = []
    seen_ids = set()
    for html in htmls:
        offer = parse_offer(html, ds)
        if offer is None:
            continue

        if offer["ID"] in seen_ids:
            logger.info(f"Oferta {offer['ID']} jest juz w zbiorze")
            continue
        seen_ids.add(offer["ID"])
        offers.append(offer)

    return offers


def _load_next_data(html: str) -> dict | None:
    """Zwraca sparsowany JSON `__NEXT_DATA__` albo None, gdy strona go nie ma"""
    script_tag = BeautifulSoup(html, "html.parser").find("script", id="__NEXT_DATA__")
    if not script_tag:
        return None
    return json.loads(script_tag.get_text())


def get_total_pages(html: str) -> int:
    """Zwraca liczbę stron wyników z JSON-a `__NEXT_DATA__` strony wyszukiwania Otodom.

    Otodom osadza w HTML-u dane strony (Next.js) w tagu
    `<script id="__NEXT_DATA__">`; liczba stron jest w
    `props.pageProps.data.searchAds.pagination.totalPages`.

    Raises:
        ValueError: gdy w HTML-u nie ma tagu `__NEXT_DATA__` (prawdopodobna zmiana
            struktury strony). Scraping ma się wtedy zatrzymać, zamiast pobrać
            niepełne dane.
    """
    data = _load_next_data(html)
    if data is None:
        raise ValueError(
            "W pliku HTML brakuje liczby stron (tag __NEXT_DATA__). "
            "Prawdopodobna zmiana kodu strony Otodom."
        )

    return data["props"]["pageProps"]["data"]["searchAds"]["pagination"]["totalPages"]


def count_listing_items(html: str) -> int | None:
    """Liczba ogłoszeń w `__NEXT_DATA__`; None, gdy strona nie ma tego JSON-a"""

    data = _load_next_data(html)
    if data is None:
        return None

    return len(data["props"]["pageProps"]["data"]["searchAds"]["items"])
