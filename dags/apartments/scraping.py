import logging
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from .config import CITIES
from .parsing import (
    get_listing_id,
    get_listing_items,
    get_pagination,
    slim_listing_item,
)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept-Language": "pl-PL,pl;q=0.9,en-US;q=0.8,en;q=0.7",
}
MAX_PAGES = 150
BASE_URL = "https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/"
PAGE_PAUSE = 5  # Sekundy przerwy przed każdym żądaniem, żeby nie obciążyć strony


logger = logging.getLogger(__name__)


def build_session() -> requests.Session:
    """Sesja HTTP, która sama ponawia nieudane żądania (do 3 razy, przerwy 2/4/8 s).

    Ponawia timeouty, błędy połączenia i odpowiedzi 429/5xx/408, bo to zwykle chwilowe
    problemy serwera. Nie ponawia 403/404: blokada albo brak strony się nie naprawią,
    a kolejne próby tylko obciążają serwis.
    """
    session = requests.Session()
    retries = Retry(
        total=3, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504, 408]
    )
    session.mount("https://", HTTPAdapter(max_retries=retries))
    return session


def fetch_page(session: requests.Session, page: int, city: str) -> str:
    """Pobiera jedną stronę wyników wyszukiwania i zwraca jej HTML."""
    time.sleep(PAGE_PAUSE)
    url = f"{BASE_URL}slaskie/{city}/{city}/{city}?limit=72&page={page}"
    result = session.get(url, headers=HEADERS, timeout=10)
    result.raise_for_status()
    return result.text


def fetch_offers(
    max_pages: int = MAX_PAGES, session: requests.Session | None = None
) -> tuple[list[dict], int]:
    """Pobiera ogłoszenia ze wszystkich stron wyników dla miasta `city` (JSON `__NEXT_DATA__`)."""
    logger.info("Start")
    if session is None:
        session = build_session()
    lista_mieszkan: list[dict] = []
    seen_ids: set[str] = set()
    for city in CITIES:
        seen_ids_in_city: set[str] = set()
        first_html = fetch_page(session, 1, city)
        pagination = get_pagination(first_html)
        total_pages = pagination["totalPages"]
        if total_pages > max_pages:
            logger.warning(
                f"Otodom podaje {total_pages} stron dla miasta {CITIES[city]}, pobieram tylko {max_pages}."
            )
            total_pages = max_pages

        for page in range(1, total_pages + 1):
            html = first_html if page == 1 else fetch_page(session, page, city)
            try:
                items = get_listing_items(html)
            except ValueError as e:
                raise ValueError(
                    f"Strona {page} dla miasta {city} nie ma __NEXT_DATA__. "
                    "Możliwe przyczyny: captcha, blokada, zmiana strony Otodom."
                ) from e

            for item in items:
                lista_mieszkan.append(slim_listing_item(item))
                if item["estate"] == "FLAT":
                    offer_id = get_listing_id(item)
                    seen_ids.add(offer_id)
                    seen_ids_in_city.add(offer_id)
            logger.info(
                f"Strona {page}/{total_pages}: {len(items)} ogłoszeń. Miasto: {CITIES[city]}"
            )

        total_items = pagination.get("totalItems")
        logger.info(
            f"Pobrano {len(seen_ids_in_city)} unikalnych ofert z {total_pages} stron dla miasta {CITIES[city]}."
        )
        if total_items:
            logger.info(
                f"Otodom deklaruje {total_items} ogłoszeń ({len(seen_ids_in_city) / total_items:.2%}) dla miasta {CITIES[city]}."
            )
    logger.info(f"Pobrano łącznie {len(seen_ids)} ofert.")
    return lista_mieszkan, len(seen_ids)
