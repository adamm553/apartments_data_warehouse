import logging
import time

import requests
from bs4 import BeautifulSoup, Tag
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from .parsing import count_listing_items, get_apartment_ids, get_total_pages

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept-Language": "pl-PL,pl;q=0.9,en-US;q=0.8,en;q=0.7",
}
MAX_PAGES = 150
BASE_URL = "https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/"
PAGE_PAUSE = 5  # Sekundy przerwy przed każdym żądaniem, żeby nie obciążyć strony
MIN_ARTICLES_PER_PAGE = 20  # Normalnie na stronie jest około 60-70 wartości
THIN_PAGE_RETRIES = 2  # łączna liczba prób wyniesie 3
THIN_PAGE_PAUSE = 30  # Przy chudej stronie trzeba zwiększyć czas oczekiwania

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
    total_pages = get_total_pages(first_html)
    if total_pages > max_pages:
        logger.warning(
            f"Otodom podaje {total_pages} stron, pobieram tylko {max_pages}."
        )
        total_pages = max_pages

    for page in range(1, total_pages + 1):
        html = first_html if page == 1 else fetch_page(session, page)
        oferty = BeautifulSoup(html, "html.parser").find_all("article")

        retries_left = THIN_PAGE_RETRIES
        while page < total_pages and len(oferty) < MIN_ARTICLES_PER_PAGE:
            if retries_left == 0:
                raise ValueError(
                    f"Strona nadal chuda po {THIN_PAGE_RETRIES + 1} próbach "
                    f"(numer strony {page}/{total_pages}, {len(oferty)} artykułów). "
                    "Możliwa blokada lub zmiana strony Otodom."
                )
            json_items = count_listing_items(html)
            logger.warning(
                f"Chuda strona {page}/{total_pages}: {len(oferty)} artykułów w HTML, "
                f"ogłoszeń w __NEXT_DATA__: {json_items if json_items is not None else 'brak JSON-a'}, ponawiam."
            )
            time.sleep(THIN_PAGE_PAUSE)
            html = fetch_page(session, page)
            oferty = BeautifulSoup(html, "html.parser").find_all("article")
            retries_left -= 1

        lista_mieszkan.extend(oferty)
        seen_ids.update(get_apartment_ids(oferty))
        logger.info(f"Strona {page}/{total_pages}: {len(oferty)} artykułów.")

    logger.info(f"Pobrano {len(seen_ids)} unikalnych ofert z {total_pages} stron.")
    return [str(x) for x in lista_mieszkan], len(seen_ids)
