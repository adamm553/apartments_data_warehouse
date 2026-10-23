"""Fałszywe połączenie z bazą do testów: zapisuje zapytania zamiast je wykonywać.

Udaje to, czego używa kod ładujący z połączeniem psycopg2: `with conn:` (transakcja:
commit na końcu bloku, rollback przy wyjątku), `conn.cursor()` jako context manager,
`cursor.execute` i `cursor.executemany`.
"""

from typing import Self


class FakeCursor:
    def __init__(self, connection: "FakeConnection"):
        self.connection = connection

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False

    def execute(self, sql: str, params=None) -> None:
        self.connection.log.append(("execute", sql, params))

    def executemany(self, sql: str, rows) -> None:
        if self.connection.fail_on_insert:
            raise RuntimeError("Symulowana awaria w trakcie INSERT")
        self.connection.log.append(("executemany", sql, list(rows)))


class FakeConnection:
    """`log` to lista wykonanych operacji w kolejności: ("execute"/"executemany", sql, parametry),
    a także ("commit",) i ("rollback",) przy wyjściu z bloku `with conn:`."""

    def __init__(self, fail_on_insert: bool = False):
        self.log: list[tuple] = []
        self.fail_on_insert = fail_on_insert

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.log.append(("rollback",) if exc_type else ("commit",))
        return False  # wyjątek leci dalej, jak w psycopg2
