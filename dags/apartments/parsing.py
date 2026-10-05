from bs4 import BeautifulSoup
import logging


def get_apartment_id(article) -> str | None:
    link_tag = article.find('a')
    if not link_tag:
        return None
    href = link_tag.get('href', '')
    if '-ID' in href:
        apartment_id = href.split('-ID')[-1]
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

    price_span = soup.find('span', attrs={'data-sentry-element': 'MainPrice'})
    if price_span:
        cena = price_span.get_text(strip=True)

    

    rooms = soup.find('span', string=lambda t: t and 'pok' in t)
    if rooms:
        pokoje = rooms.get_text(strip=True)

    area = soup.find('span', string=lambda t: t and 'm²' in t and "zł" not in t)
    if area:
        powierzchnia = area.get_text(strip=True)

    address = soup.find('p', attrs={'data-sentry-component': "Address"})
    if address:
        adres = address.get_text(strip=True)
        roz_adres = [part.strip() for part in adres.split(",")]

    if len(roz_adres) < 3:
        logging.warning(f"Pomijam ofertę {bk}: niepełny adres {roz_adres}")
        return None

    if len(roz_adres) == 4:
        ulica = roz_adres[-4]
    else:
        ulica = None

    floor_tag = soup.find('span', string=lambda t: t and 'piętro' in t)

    if floor_tag:
        pietro = floor_tag.get_text(strip=True)
    else:
        parter_tag = soup.find('span', string=lambda t: t and 'parter' in t.lower())
        pietro = parter_tag.get_text(strip=True) if parter_tag else "Brak danych"


    title_tag = soup.find('p', attrs={'data-cy': 'listing-item-title'})
    if title_tag:
        tytul = title_tag.get_text(strip=True)

    return {
        'ID': bk,
        'Tytuł': tytul,
        'Cena': cena,
        "Pokoje": pokoje,
        "Powierzchnia": powierzchnia,
        "Ulica": ulica,
        "Dzielnica": roz_adres[-3],
        "Miasto": roz_adres[-2],
        "Piętro": pietro,
        "Data dodania": ds
    }


def parse_offers(htmls: list[str], ds: str) -> list[dict]:
    """Parsuje HTML wielu ofert do listy słowników. Duplikaty są pomijane. Zwraca pustą listę, gdy nie ma żadnych wartości."""
    offers = []
    seen_ids = set()
    for html in htmls:
        offer = parse_offer(html, ds)
        if offer is None:
            continue

        if offer['ID'] in seen_ids:
            logging.info(f"Oferta {offer['ID']} jest juz w zbiorze")
            continue
        seen_ids.add(offer['ID'])
        offers.append(offer)

    return offers


def transform_data(lista: list):
        dane_mieszkan = []
        seen_ids = set()
        for x in lista:
            x = BeautifulSoup(x, "html.parser")
            cena = None
            pokoje = None 
            powierzchnia = None
            tytul = None
            pietro = "Brak danych" 
            roz_adres = []


            price_span = x.find('span', attrs={'data-sentry-element': 'MainPrice'})
            if price_span:
                cena = price_span.get_text(strip=True)

            link_tag = x.find('a')
            if not link_tag:
                continue
            href = link_tag.get('href', '')
            if "-ID" in href:
                bk = href.split('-ID')[-1]
                if bk in seen_ids:
                    logging.info(f"Duplikat oferty {bk}")
                    continue
                else:
                    seen_ids.add(bk)
            else:
                bk = None
            if not bk:
                continue


            rooms = x.find('span', string=lambda t: t and 'pok' in t)
            if rooms:
                pokoje = rooms.get_text(strip=True)

            title_tag = x.find('p', attrs={'data-cy': 'listing-item-title'})

            area = x.find('span', string=lambda t: t and 'm²' in t and "zł" not in t)
            if area:
                powierzchnia = area.get_text(strip=True)

            address = x.find('p', attrs={'data-sentry-component': "Address"})
            if address: 
                adres = address.get_text(strip=True)
                roz_adres = [x.strip() for x in adres.split(",")]

            if len(roz_adres) < 3:
                logging.warning(f"Pomijam ofertę {bk}: niepełny adres {roz_adres}")
                continue

            if len(roz_adres) == 4:
                ulica = roz_adres[-4]
            else:
                ulica = None

            floor_tag = x.find('span', string=lambda t: t and 'piętro' in t)
            
            if floor_tag:
                pietro = floor_tag.get_text(strip=True)
            else:
                parter_tag = x.find('span', string=lambda t: t and 'parter' in t.lower())
                pietro = parter_tag.get_text(strip=True) if parter_tag else "Brak danych"

            if title_tag:
                tytul = title_tag.get_text(strip=True)
            

            dane_mieszkan.append({
                'ID': bk,
                'Tytuł': tytul,
                'Cena': cena,
                "Pokoje": pokoje,
                "Powierzchnia": powierzchnia,
                "Ulica": ulica,
                "Dzielnica": roz_adres[-3],
                "Miasto": roz_adres[-2],
                "Piętro": pietro,
                "Data dodania": data_uruchomienia
                })


        return dane_mieszkan