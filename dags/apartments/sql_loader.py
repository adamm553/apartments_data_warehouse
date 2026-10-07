from pathlib import Path


SQL_DIR = Path(__file__).parent / "sql" 


def load_sql(name: str, directory: Path = SQL_DIR) -> str:
    """Zwraca treść pliku sql. W przypadku braku pliku funkcja zwraca ValueError"""
    path = directory / name
    content = path.read_text(encoding='utf-8')

    if not content.strip():
        raise ValueError(f"Plik SQL {name} jest pusty")

    return content

