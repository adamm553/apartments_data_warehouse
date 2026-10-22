import json
import logging

from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


# Enumy z `__NEXT_DATA__` → liczby. Nieznane wartości są przepuszczane bez zmian
# (`.get(x, x)`), żeby `clean_floor`/`clean_rooms` w stagingu zalogowały je jak nieznany tekst z HTML-a.
# ABOVE_TENTH → 10: tyle dawał dawny parser HTML (cyfry z „> 10”), a test dbt na piętrze ma zakres -1..10.
FLOOR_MAPPING = {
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

ROOM_MAPPING = {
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

LISTING_FIELDS = (
    "slug",
    "estate",
    "title",
    "totalPrice",
    "roomsNumber",
    "areaInSquareMeters",
    "floorNumber",
    "location",
)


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


def get_listing_id(item: dict) -> str:
    """ID oferty z `slug` ogłoszenia (fragment po `-ID`)."""
    bk = item["slug"].split("-ID")[-1]
    return bk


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


def get_pagination(html: str) -> dict:
    """Zwraca słownik `pagination` z JSON-a `__NEXT_DATA__` strony wyszukiwania Otodom.

    Zawiera m.in. `totalPages` (liczba stron wyników) i `totalItems` (liczba ogłoszeń,
    razem z inwestycjami deweloperskimi).

    Raises:
        ValueError: gdy w HTML-u nie ma tagu `__NEXT_DATA__` (captcha, blokada albo
            zmiana struktury strony). Bez liczby stron scraping nie może ruszyć.
    """
    data = _load_next_data(html)
    if data is None:
        raise ValueError(
            "W pliku HTML brakuje liczby stron (tag __NEXT_DATA__). "
            "Możliwe przyczyny: captcha, blokada, zmiana strony Otodom."
        )

    return data["props"]["pageProps"]["data"]["searchAds"]["pagination"]


def count_listing_items(html: str) -> int | None:
    """Liczba ogłoszeń w `__NEXT_DATA__`; None, gdy strona nie ma tego JSON-a"""

    data = _load_next_data(html)
    if data is None:
        return None

    return len(data["props"]["pageProps"]["data"]["searchAds"]["items"])


def get_listing_items(html: str) -> list[dict]:
    """Zwraca listę ogłoszeń (`searchAds.items`) z JSON-a `__NEXT_DATA__` strony wyników.

    Raises:
        ValueError: gdy strona nie ma `__NEXT_DATA__` (captcha, blokada, zmiana struktury).
            Pusta lista wyglądałaby jak strona bez ofert i ukryłaby problem.
    """
    data = _load_next_data(html)
    if data is None:
        raise ValueError("W stronie brakuje jsona. Możliwa awaria.")
    items = data["props"]["pageProps"]["data"]["searchAds"]["items"]
    return items


def parse_listing_item(item: dict, ds: str) -> dict | None:
    """Zamienia jedno ogłoszenie z `__NEXT_DATA__` na słownik w formacie `parse_offer`.

    Te same klucze w tej samej kolejności (od niej zależy `load_data`) i wartości, które
    `clean_*` w stagingu przetwarza tak jak tekst z HTML-a. Dzięki temu bronze, staging
    i historia SCD2 nie zmieniają się przy przejściu z HTML-a na JSON:
    - brak piętra → "Brak danych" (`clean_floor` → -1; liczba -1 w bronze dałaby 1),
    - ulica bez `clean_street` (bronze przechowuje surowe dane),
    - `Data dodania` = `ds` (data runu), a nie data dodania ogłoszenia.

    Returns:
        Słownik oferty albo None, gdy ogłoszenie nie jest mieszkaniem (`estate != "FLAT"`,
        np. inwestycja z zakresem metrażu) lub nie ma dzielnicy albo miasta
        (odpowiednik niepełnego adresu w `parse_offer`).
    """

    if item["estate"] != "FLAT":
        return None
    bk = get_listing_id(item)
    street = item["location"]["address"]["street"]
    ulica = street["name"] if street else None
    locations = item["location"]["reverseGeocoding"]["locations"]
    raw_price = item["totalPrice"]
    cena = raw_price["value"] if raw_price else None
    raw_floor = item["floorNumber"]
    pietro = (
        "Brak danych" if raw_floor is None else FLOOR_MAPPING.get(raw_floor, raw_floor)
    )
    raw_rooms = item["roomsNumber"]
    pokoje = None if raw_rooms is None else ROOM_MAPPING.get(raw_rooms, raw_rooms)
    dzielnica = None
    miasto = None
    for loc in locations:
        if loc["locationLevel"] == "district":
            dzielnica = loc["name"]
            break

    for loc in locations:
        if loc["locationLevel"] == "city_or_village":
            miasto = loc["name"]
            break
    if dzielnica is None or miasto is None:
        logger.warning(f"Pomijam ofertę {bk}. Brak dzielnicy lub miasta")
        return None
    ap = {
        "ID": bk,
        "Tytuł": item["title"],
        "Cena": cena,
        "Pokoje": pokoje,
        "Powierzchnia": item["areaInSquareMeters"],
        "Ulica": ulica,
        "Dzielnica": dzielnica,
        "Miasto": miasto,
        "Piętro": pietro,
        "Data dodania": ds,
    }

    return ap


def parse_listing_items(items: list[dict], ds: str) -> list[dict]:
    """Zamienia listę ogłoszeń z `__NEXT_DATA__` na listę słowników jak `parse_offers`.

    Pomija ogłoszenia, dla których `parse_listing_item` zwraca None, oraz duplikaty po ID
    (ta sama oferta może pojawić się na kilku stronach wyników). Pusta lista, gdy nic nie zostało.
    """
    flats = []
    seen_ids = set()
    for item in items:
        offer = parse_listing_item(item, ds)
        if offer is None:
            continue

        if offer["ID"] in seen_ids:
            logger.info(f"Oferta {offer['ID']} jest już w zbiorze.")
            continue
        seen_ids.add(offer["ID"])
        flats.append(offer)

    return flats


def slim_listing_item(item: dict) -> dict:
    """..."""
    return {key: item[key] for key in LISTING_FIELDS}
