import pytest

from apartments.sql_loader import load_sql


def test_load_sql_returns_file_content():
    # Act
    sql = load_sql("silver_create.sql")

    # Assert
    assert "apartments_silver" in sql


def test_load_sql_raises_for_missing_file():
    with pytest.raises(FileNotFoundError):
        load_sql("nie.sql")


def test_load_sql_raises_for_empty_file(tmp_path):
    # Arrange 
    (tmp_path / "empty.sql").write_text("")

    # Act + Assert
    with pytest.raises(ValueError):
        load_sql("empty.sql", directory=tmp_path)