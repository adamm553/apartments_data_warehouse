import logging
import time

import requests
from bs4 import BeautifulSoup, Tag
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from .parsing import count_listing_items, get_apartment_ids, get_pagination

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


def fetch_page(session: requests.Session, page: int) -> str:
    """Pobiera jedną stronę wyników wyszukiwania i zwraca jej HTML."""
    time.sleep(PAGE_PAUSE)
    url = f"{BASE_URL}slaskie/katowice/katowice/katowice?limit=72&page={page}"
    result = session.get(url, headers=HEADERS, timeout=10)
    result.raise_for_status()
    return result.text


def fetch_offers(
    max_pages: int = MAX_PAGES, session: requests.Session | None = None
) -> tuple[list[str], int]:
    logger.info("Start")
    if session is None:
        session = build_session()
    lista_mieszkan: list[Tag] = []
    seen_ids: set[str] = set()

    first_html = fetch_page(session, 1)
    pagination = get_pagination(first_html)
    total_pages = pagination["totalPages"]
    if total_pages > max_pages:
        logger.warning(
            f"Otodom podaje {total_pages} stron, pobieram tylko {max_pages}."
        )
        total_pages = max_pages

    for page in range(1, total_pages + 1):
        html = first_html if page == 1 else fetch_page(session, page)
        oferty = BeautifulSoup(html, "html.parser").find_all("article")

        if count_listing_items(html) is None:
            raise ValueError(
                f"Strona {page} nie ma __NEXT_DATA__. Możliwe przyczyny: captcha, blokada, zmiana strony Otodom."
            )

        lista_mieszkan.extend(oferty)
        seen_ids.update(get_apartment_ids(oferty))
        logger.info(f"Strona {page}/{total_pages}: {len(oferty)} artykułów.")

    total_items = pagination.get("totalItems")
    logger.info(f"Pobrano {len(seen_ids)} unikalnych ofert z {total_pages} stron.")
    if total_items:
        logger.info(
            f"Otodom deklaruje {total_items} ogłoszeń ({len(seen_ids) / total_items:.2%})"
        )
    return [str(x) for x in lista_mieszkan], len(seen_ids)
