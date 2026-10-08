from datetime import datetime, timedelta, timezone

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from apartments.cleansing import clean_offers
from apartments.notifications import notify_failure, notify_success, send_telegram
from apartments.parsing import parse_offers
from apartments.scraping import fetch_offers
from apartments.sql_loader import load_sql


@dag(
    schedule_interval="@daily",
    # start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    start_date=datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["etl", "python"],
    on_success_callback=notify_success,
    on_failure_callback=notify_failure,
)
def apartment_scrapper():
    @task
    def extract_data(**kwargs):
        lista_mieszkan, offer_count = fetch_offers()
        kwargs["ti"].xcom_push(key="offer_count", value=offer_count)

        return lista_mieszkan

    @task
    def transform_data(htmls: list, **kwargs):
        data_uruchomienia = kwargs.get("ds")

        return parse_offers(htmls, data_uruchomienia)

    @task
    def load_data(dane: list):
        dane_do_bazy = [tuple(x.values()) for x in dane]
        hook = PostgresHook(postgres_conn_id="my_postgres_conn")
        bronze_create = load_sql("bronze_create.sql")
        hook.run(bronze_create)
        hook.insert_rows(
            table="apartments_bronze",
            rows=dane_do_bazy,
            replace=True,
            replace_index=["BK", "data_dodania"],
            target_fields=[
                "BK",
                "tytul",
                "cena",
                "pokoje",
                "powierzchnia",
                "ulica",
                "dzielnica",
                "miasto",
                "piętro",
                "data_dodania",
            ],
        )

    @task
    def create_staging_table(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id="my_postgres_conn")
        engine = hook.get_sqlalchemy_engine()
        df = pd.read_sql_query(
            "SELECT * FROM apartments_bronze WHERE data_dodania = %(data)s",
            con=engine,
            params={"data": data_uruchomienia},
        )

        cleaned_df = clean_offers(df)

        cleaned_df.to_sql(
            name="stg_apartments", con=engine, if_exists="replace", index=False
        )

    @task
    def process_silver_layer(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id="my_postgres_conn")
        create_sql = load_sql("silver_create.sql")
        update_sql = load_sql("silver_update.sql")
        insert_sql = load_sql("silver_insert.sql")

        # update jest wykonywany najpierw po to, zeby potencjalnie zamknąć rekordy które znikają, wstawiając w valid_to datę kończącą. Inaczej proces moze być źle rozpoznany.
        hook.run(
            [create_sql, update_sql, insert_sql], parameters={"data": data_uruchomienia}
        )

    @task
    def process_gold_layer():
        hook = PostgresHook(postgres_conn_id="my_postgres_conn")
        # zmiana logiki wymaga ręcznego DROP MATERIALIZED VIEW
        create_sql = load_sql("gold_new_offers_by_district.sql")
        refresh_sql = """
        REFRESH MATERIALIZED VIEW gold_new_offers_by_district;
        """

        hook.run([create_sql, refresh_sql])

    @task
    def send_recommendations(**kwargs):
        data_uruchomienia = kwargs.get("ds")
        hook = PostgresHook(postgres_conn_id="my_postgres_conn")

        create_view_sql = load_sql("gold_recommended_offers.sql")
        hook.run(create_view_sql)

        select_sql = """
            SELECT bk, dzielnica
            FROM gold_recommended_offers
            WHERE pierwsza_data_dodania = %(data)s
            ORDER BY cena / powierzchnia
            LIMIT 5
        """

        oferty = hook.get_records(select_sql, parameters={"data": data_uruchomienia})
        polecane_oferty = [f"Polecane oferty z dnia {data_uruchomienia}:"]
        if len(oferty) == 0:
            pusta_wiadomosc = f"Brak polecanych ofert z dnia {data_uruchomienia}"
            send_telegram(pusta_wiadomosc)
        else:
            for bk, dzielnica in oferty:
                polecane_oferty.append(
                    f"{dzielnica} -> https://www.otodom.pl/pl/oferta/ID{bk}"
                )
            wiadomosc = "\n".join(polecane_oferty)
            send_telegram(wiadomosc)

    raw = extract_data()
    transformed_data = transform_data(raw)
    load_task = load_data(transformed_data)

    (
        load_task
        >> create_staging_table()
        >> process_silver_layer()
        >> [process_gold_layer(), send_recommendations()]
    )


dag_instance = apartment_scrapper()
