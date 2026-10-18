import json
import logging

from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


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
    soup = BeautifulSoup(html, "html.parser")
    script_tag = soup.find("script", id="__NEXT_DATA__")
    if not script_tag:
        raise ValueError(
            "W pliku HTML brakuje liczby stron (tag __NEXT_DATA__). Prawdopobna zmiana kodu strony otodom."
        )
    text = script_tag.get_text()
    data = json.loads(text)

    return data["props"]["pageProps"]["data"]["searchAds"]["pagination"]["totalPages"]
