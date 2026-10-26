from .sql_loader import load_sql

# Klucze słownika z parse_listing_item w kolejności kolumn w sql/bronze_insert.sql
# (BK, tytul, cena, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro, data_dodania).
BRONZE_KEYS = (
    "ID",
    "Tytuł",
    "Cena",
    "Pokoje",
    "Powierzchnia",
    "Ulica",
    "Dzielnica",
    "Miasto",
    "Piętro",
    "Data dodania",
)


def replace_bronze_day(conn, rows: list[tuple], ds: str) -> None:
    """Usuwa i wstawia rekordy w brozne w jednej transakcji."""
    delete_sql = load_sql("bronze_delete_day.sql")
    insert_sql = load_sql("bronze_insert.sql")

    with conn, conn.cursor() as cur:
        cur.execute(delete_sql, {"data": ds})
        cur.executemany(insert_sql, rows)


def offers_to_bronze_rows(offers: list[dict]) -> list[tuple]:
    """Zamienia oferty na krotki w kolejności kolumn bronze, niezależnie od kolejności kluczy w słowniku."""
    rows = []
    for offer in offers:
        values = []
        for key in BRONZE_KEYS:
            values.append(offer[key])
        rows.append(tuple(values))
    return rows
