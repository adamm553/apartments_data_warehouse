from pathlib import Path


def load_sql(name: str) -> str:
    """Zwraca treść pliku sql"""
    path = Path(__file__).parent / "sql" / name
    content = path.read_text(encoding='utf-8')

    return content

