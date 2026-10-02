from airflow.decorators import dag, task 
from datetime import datetime, timedelta
from bs4 import BeautifulSoup
import requests
import time 
import pandas as pd 
import logging
from airflow.models import Variable
from zoneinfo import ZoneInfo
from airflow.providers.postgres.hooks.postgres import PostgresHook


def current_time_pl():
    return datetime.now(ZoneInfo("Europe/Warsaw")).strftime('%H:%M:%S')

def send_telegram(text):
    telegram_id = Variable.get("telegram_id")
    api_token = Variable.get("telegram_api_token")

    url = f'https://api.telegram.org/bot{api_token}/sendMessage'
    data = {'chat_id':telegram_id, 'text':text}
    response = requests.post(url, data, timeout=10)
    response.raise_for_status()

def notify_success(context):
    data_uruchomienia = context["ds"]
    liczba_ofert = context['ti'].xcom_pull(task_ids="extract_data", key="offer_count")
    success = f"Dane mieszkań z dnia {data_uruchomienia} zostały załadowane o godzinie {current_time_pl()}. Liczba ofert: {liczba_ofert}"
    send_telegram(success)

def notify_failure(context):
    reason = context.get('reason')
    data_uruchomienia = context["ds"]
    failed = f"Dane mieszkań z dnia {data_uruchomienia} nie zostały załadowane o godzinie {current_time_pl()}. Powód: {reason}"
    send_telegram(failed)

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

@dag(
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"retries":1, "retry_delay": timedelta(minutes=5)},
    tags=['etl', 'python'],
    on_success_callback=notify_success,
    on_failure_callback=notify_failure
)

def apartment_scrapper():
    @task
    def extract_data(**kwargs):
        logging.info("Start")
        lista_mieszkan = []
        headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                "Accept-Language": "pl-PL,pl;q=0.9,en-US;q=0.8,en;q=0.7"
        }
        page = 1
        MAX_PAGES = 150
        seen_ids = set()
        while page <= MAX_PAGES:
            time.sleep(5)
            url = f"https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/slaskie/katowice/katowice/katowice?limit=72&page={page}"
            result = requests.get(url, headers=headers, timeout=10)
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
            logging.warning(f"Osiągnięto limit MAX_PAGES={MAX_PAGES}, nie wszystkie strony mogły zostać pobrane.")
 
        logging.info(f"Znaleziono {len(lista_mieszkan)} ofert.")
        kwargs['ti'].xcom_push(key="offer_count", value=len(seen_ids))
        return [str(x) for x in lista_mieszkan]

    @task
    def transform_data(lista: list, **kwargs):
        data_uruchomienia = kwargs.get("ds")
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

    @task
    def load_data(dane: list):
        dane_do_bazy = [tuple(x.values()) for x in dane]
        hook = PostgresHook(postgres_conn_id='my_postgres_conn')
        hook.run("""
            CREATE TABLE IF NOT EXISTS apartments_bronze (
                id serial primary key,
                BK varchar,
                tytul varchar,
                cena varchar,
                pokoje varchar,
                powierzchnia varchar,
                ulica varchar,
                dzielnica varchar,
                miasto varchar,
                piętro varchar,
                data_dodania timestamp,
                UNIQUE(BK, data_dodania) 
            )
        """)
        hook.insert_rows(table="apartments_bronze", 
                        rows=dane_do_bazy, 
                        replace=True,
                        replace_index=["BK", "data_dodania"],
                        target_fields=["BK", "tytul", "cena", "pokoje", "powierzchnia", "ulica", "dzielnica", "miasto", "piętro", "data_dodania"])

    @task
    def create_staging_table(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id='my_postgres_conn')
        engine = hook.get_sqlalchemy_engine()
        df = pd.read_sql_query("SELECT * FROM apartments_bronze WHERE data_dodania = %(data)s", con=engine, params={"data": data_uruchomienia})

        #powierzchnia
        df = df[~df['powierzchnia'].str.contains('-')]
        df['powierzchnia'] = df['powierzchnia'].str.replace("m²", "")
        df['powierzchnia'] = df['powierzchnia'].str.replace(",", ".").str.strip()
        df['powierzchnia'] = df['powierzchnia'].astype(float)

        #pokoje
        df = df[~df['pokoje'].str.contains('-')]
        df['pokoje'] = df['pokoje'].str.replace(r"\D+", "", regex=True)
        df['pokoje'] = df['pokoje'].astype("int")

        #cena
        df['cena'] = df['cena'].str.replace(r"[^\d,]+", "", regex=True)
        df['cena'] = df['cena'].str.replace(",", '.')
        df['cena'] = pd.to_numeric(df['cena'], downcast="integer", errors="coerce")
        df['cena'] = df['cena'].round()


        #piętro 
        df['piętro'] = df['piętro'].str.replace("parter", "0")
        df['piętro'] = df['piętro'].str.replace("Brak danych", "-1")
        df['piętro'] = df['piętro'].str.replace("+", "")
        df['piętro'] = df['piętro'].str.replace(r"\D+", "", regex=True)
        df['piętro'] = df['piętro'].astype(int)

        #adresy
        df = df[df["miasto"]=="Katowice"]

        #ulica
        df['ulica'] = df['ulica'].str.replace("ul.", "").str.strip()
        logging.info(df['ulica'].head())

        df = df.drop(["id", "data_dodania"], axis=1)
        df.to_sql(
            name="stg_apartments",
            con=engine,
            if_exists="replace",
            index=False
        )

    @task
    def process_silver_layer(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id='my_postgres_conn')
        create_sql = """
        CREATE TABLE IF NOT EXISTS apartments_silver (
                        id SERIAL PRIMARY KEY,
                        BK varchar,
                        tytul varchar,
                        cena integer,
                        pokoje integer,
                        powierzchnia double precision,
                        ulica varchar,
                        dzielnica varchar,
                        miasto varchar,
                        piętro integer,
                        valid_from date,
                        valid_to date,
                        UNIQUE(BK, valid_to)    
        );"""

        update_sql = """
        UPDATE apartments_silver s
        SET valid_to = %(data)s
        WHERE s.valid_to = '9999-12-31'
            AND NOT EXISTS (
            SELECT 1
            FROM stg_apartments st
            WHERE st.bk = s.bk
                AND st.cena IS NOT DISTINCT FROM s.cena
                AND st.tytul IS NOT DISTINCT FROM s.tytul
                AND st.pokoje IS NOT DISTINCT FROM s.pokoje
                AND st.powierzchnia IS NOT DISTINCT FROM s.powierzchnia
                AND st.ulica IS NOT DISTINCT FROM s.ulica
                AND st.dzielnica IS NOT DISTINCT FROM s.dzielnica
                AND st.miasto IS NOT DISTINCT FROM s.miasto
                AND st.piętro IS NOT DISTINCT FROM s.piętro );
        """

        insert_sql = """
        INSERT INTO apartments_silver (BK, tytul, cena, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro, valid_from, valid_to)
        SELECT 
            st.BK, st.tytul, st.cena, st.pokoje, st.powierzchnia, st.ulica, st.dzielnica, st.miasto, st.piętro, %(data)s, '9999-12-31'
        FROM stg_apartments st
        WHERE NOT EXISTS (
            SELECT 1 
            FROM apartments_silver s
            WHERE s.bk = st.bk
                AND s.valid_to = '9999-12-31');
        """

        # update jest wykonywany najpierw po to, zeby potencjalnie zamknąć rekordy które znikają, wstawiając w valid_to datę kończącą. Inaczej proces moze być źle rozpoznany. 
        hook.run([create_sql, update_sql, insert_sql], parameters={"data":data_uruchomienia})

    @task
    def process_gold_layer():
        hook = PostgresHook(postgres_conn_id='my_postgres_conn')
        # zmiana logiki wymaga ręcznego DROP MATERIALIZED VIEW
        create_sql = """
        CREATE MATERIALIZED VIEW IF NOT EXISTS gold_new_offers_by_district AS 
        WITH pierw AS (
        SELECT bk, min(valid_from) AS najst_data
        FROM apartments_silver
        GROUP BY bk)

        SELECT t.dzielnica, p.najst_data, count(*) AS liczba_ofert 
        FROM pierw p
        INNER JOIN apartments_silver t 
        ON p.bk = t.bk AND t.valid_from = p.najst_data
        GROUP BY t.dzielnica, p.najst_data;
        """

        refresh_sql = """
        REFRESH MATERIALIZED VIEW gold_new_offers_by_district;
        """

        hook.run([create_sql, refresh_sql])

    @task 
    def send_recommendations(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id='my_postgres_conn')

        create_view_sql = """
            CREATE OR REPLACE VIEW gold_recommended_offers AS 
            WITH pierw AS (
            SELECT bk, min(valid_from) AS najst_data
            FROM apartments_silver
            GROUP BY bk)
    
            SELECT p.bk, ap.tytul, ap.cena, ap.powierzchnia, ap.dzielnica, p.najst_data as pierwsza_data_dodania FROM pierw p
            inner join apartments_silver ap on p.bk = ap.bk
            where ap.valid_from = p.najst_data 
            and ap.valid_to = '9999-12-31'
            and ap.cena between 350000 and 450000
            and ap.pokoje = 3
            and ap.powierzchnia between 40 and 55
            and ap.dzielnica in ('Dąb', 'Osiedle Witosa', 'Giszowiec', 'Osiedle Tysiąclecia', 'Ligota-Panewniki', 'Koszutka', 'Osiedle Paderewskiego-Muchowiec', 'Wełnowiec-Józefowiec', 'Piotrowice-Ochojec', 'Załęska Hałda-Brynów');
        """
        hook.run(create_view_sql)

        select_sql = """
            SELECT bk, dzielnica
            FROM gold_recommended_offers
            WHERE pierwsza_data_dodania = %(data)s
            ORDER BY cena / powierzchnia
            LIMIT 5
        """

        oferty = hook.get_records(select_sql, parameters={"data":data_uruchomienia})
        polecane_oferty = [f"Polecane oferty z dnia {data_uruchomienia}:"]
        if len(oferty) == 0:
            pusta_wiadomosc = f"Brak polecanych ofert z dnia {data_uruchomienia}"
            send_telegram(pusta_wiadomosc)
        else:
            for bk, dzielnica in oferty:
                polecane_oferty.append(f"{dzielnica} -> https://www.otodom.pl/pl/oferta/ID{bk}")
            wiadomosc = "\n".join(polecane_oferty)
            send_telegram(wiadomosc)



    raw = extract_data()
    transformed_data = transform_data(raw)
    load_task = load_data(transformed_data)

    load_task >> create_staging_table() >> process_silver_layer() >> [process_gold_layer(), send_recommendations()]

dag_instance = apartment_scrapper()