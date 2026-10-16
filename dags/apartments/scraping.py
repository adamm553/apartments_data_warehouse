import logging
import time

import requests
from bs4 import BeautifulSoup, Tag
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from .parsing import get_apartment_ids

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept-Language": "pl-PL,pl;q=0.9,en-US;q=0.8,en;q=0.7",
}
MAX_PAGES = 150
BASE_URL = "https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/"
MIN_EXPECTED_PAGES = 10  # stan na 16.10: norma to około 35-43 strony.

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


def fetch_offers(
    max_pages: int = MAX_PAGES, session: requests.Session | None = None
) -> tuple[list[str], int]:
    logger.info("Start")
    if session is None:
        session = build_session()
    lista_mieszkan: list[Tag] = []
    page = 1
    seen_ids: set[str] = set()
    while page <= max_pages:
        time.sleep(5)
        url = f"{BASE_URL}slaskie/katowice/katowice/katowice?limit=72&page={page}"
        result = session.get(url, headers=HEADERS, timeout=10)
        result.raise_for_status()
        doc = BeautifulSoup(result.content, "html.parser")
        oferty = doc.find_all("article")
        id_strony = get_apartment_ids(oferty)

        nowe_id = id_strony - seen_ids
        if not nowe_id:
            if page > MIN_EXPECTED_PAGES:
                logger.info(
                    f"Na stronie {page} znaleziono {len(oferty)} artykułów i {len(id_strony)} ID ofert."
                )
            else:
                logger.warning(
                    f"Możliwa awaria strony!!! Scraping zatrzymał się na stronie {page}."
                    f"{len(oferty)} artykułów i {len(id_strony)} ID ofert."
                )
            break
        logger.info(f"Strona {page}: {len(nowe_id)} nowych ofert.")
        lista_mieszkan.extend(oferty)
        seen_ids.update(id_strony)
        page += 1
    else:
        logger.warning(
            f"Osiągnięto limit max_pages={max_pages}, nie wszystkie strony mogły zostać pobrane."
        )

    logger.info(f"Znaleziono {len(lista_mieszkan)} ofert.")
    return [str(x) for x in lista_mieszkan], len(seen_ids)
