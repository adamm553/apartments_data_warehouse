from .sql_loader import load_sql


def replace_bronze_day(conn, rows: list[tuple], ds: str) -> None:
    """Usuwa i wstawia rekordy w brozne w jednej transakcji."""
    delete_sql = load_sql("bronze_delete_day.sql")
    insert_sql = load_sql("bronze_insert.sql")

    with conn, conn.cursor() as cur:
        cur.execute(delete_sql, {"data": ds})
        cur.executemany(insert_sql, rows)
