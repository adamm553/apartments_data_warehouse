from airflow.decorators import dag, task 
from datetime import datetime, timedelta

import pandas as pd 
from airflow.providers.postgres.hooks.postgres import PostgresHook
from apartments.notifications import send_telegram, notify_success, notify_failure
from apartments.scraping import fetch_offers
from apartments.parsing import parse_offers
from apartments.cleansing import clean_offers
from apartments.sql_loader import load_sql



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
        lista_mieszkan, offer_count = fetch_offers()
        kwargs['ti'].xcom_push(key="offer_count", value=offer_count)

        return lista_mieszkan
    

    @task
    def transform_data(htmls: list, **kwargs):
        data_uruchomienia = kwargs.get("ds")
        
        return parse_offers(htmls, data_uruchomienia)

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

        cleaned_df = clean_offers(df)
        
        cleaned_df.to_sql(
            name="stg_apartments",
            con=engine,
            if_exists="replace",
            index=False
        )

    @task
    def process_silver_layer(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id='my_postgres_conn')
        create_sql = load_sql("silver_create.sql")
        update_sql = load_sql("silver_update.sql")
        insert_sql = load_sql("silver_insert.sql")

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