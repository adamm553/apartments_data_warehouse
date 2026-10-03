import logging
import requests
from bs4 import BeautifulSoup
import time

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept-Language": "pl-PL,pl;q=0.9,en-US;q=0.8,en;q=0.7",
}
MAX_PAGES = 150
BASE_URL = "https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/"


def get_apartment_ids(articles):
    ids = set()
    for article in articles:
        link_tag = article.find('a')
        if not link_tag:
            continue
        href = link_tag.get('href', '')
        if '-ID' in href:
            ids.add(href.split('-ID')[-1])
    return ids


def fetch_offers(max_pages: int = MAX_PAGES) -> tuple[list[str], int]:
    logging.info("Start")
    lista_mieszkan = []
    page = 1
    seen_ids = set()
    while page <= max_pages:
        time.sleep(5)
        url = f"{BASE_URL}slaskie/katowice/katowice/katowice?limit=72&page={page}"
        result = requests.get(url, headers=HEADERS, timeout=10)
        result.raise_for_status()
        doc = BeautifulSoup(result.content, "html.parser")
        oferty = doc.find_all('article')
        id_strony = get_apartment_ids(oferty)

        nowe_id = id_strony - seen_ids
        if not nowe_id:
            break
        logging.info(f"Strona {page}: {len(nowe_id)} nowych ofert.")
        lista_mieszkan.extend(oferty)
        seen_ids.update(id_strony)
        page += 1
    else:
        logging.warning(f"Osiągnięto limit max_pages={max_pages}, nie wszystkie strony mogły zostać pobrane.")
 
    logging.info(f"Znaleziono {len(lista_mieszkan)} ofert.")
    return [str(x) for x in lista_mieszkan], len(seen_ids)
    