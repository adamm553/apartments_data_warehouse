import json
from pathlib import Path

import pytest
from apartments.quality import (
    MAX_TELEGRAM_LENGTH,
    check_offer_volume,
    collect_failed_tests,
    find_failed_tests,
    format_quality_report,
)

RUN_RESULTS = {
    "results": [
        {
            "unique_id": "test.a.cena_range",
            "status": "warn",
            "failures": 3,
            "relation_name": "audit.cena",
        },
        {
            "unique_id": "test.a.pietro_range",
            "status": "pass",
            "failures": 0,
            "relation_name": None,
        },
        {
            "unique_id": "test.a.not_null_bk",
            "status": "fail",
            "failures": 1,
            "relation_name": "audit.bk",
        },
    ]
}
MANIFEST = {
    "nodes": {
        "test.a.cena_range": {
            "name": "cena_range",
            "config": {"meta": {"alert": "Cena poza zakresem"}},
        },
        "test.a.pietro_range": {"name": "pietro_range", "config": {"meta": {}}},
        "test.a.not_null_bk": {"name": "not_null_bk", "config": {"meta": {}}},
    }
}


@pytest.mark.parametrize(
    "today, avg_7d",
    [
        (1872, 1830),
        (915, 1830),
        (1872, None),
    ],
    ids=["normal_day", "exactly_at_threshold", "no_history"],
)
def test_check_offer_volume_passes(today, avg_7d):
    """Normalny dzień, wynik dokładnie na progu (50% średniej) i brak historii nie zatrzymują pipeline'u.

    Brak asercji jest celowy: test nie przejdzie, jeśli funkcja rzuci wyjątek.
    """
    check_offer_volume(today, avg_7d)


@pytest.mark.parametrize(
    "today, avg_7d",
    [(15, 1830), (0, 1830)],
    ids=["scraper_error", "no_offers"],
)
def test_check_offer_volume_raises(today, avg_7d):
    """Liczba ofert poniżej 50% średniej z 7 dni (np. awaria scrapera) rzuca ValueError.

    Komunikat musi zawierać dzisiejszą liczbę ofert, bo trafia do alertu na Telegram.
    """
    with pytest.raises(ValueError, match=str(today)):
        check_offer_volume(today, avg_7d)


def test_find_failed_tests_returns_only_problems():
    """Do wyniku trafiają tylko testy warn/fail/error; test pass jest pomijany."""
    # Act
    result = find_failed_tests(RUN_RESULTS, MANIFEST)

    # Assert
    assert result == [
        {
            "description": "Cena poza zakresem",
            "status": "warn",
            "failures": 3,
            "relation_name": "audit.cena",
        },
        {
            "description": "not_null_bk",
            "status": "fail",
            "failures": 1,
            "relation_name": "audit.bk",
        },
    ]


def test_find_failed_tests_returns_empty_list_when_all_pass():
    """Gdy wszystkie testy przeszły, wynik to pusta lista."""
    # Arrange
    run_results = {
        "results": [
            {
                "unique_id": "test.a.pietro_range",
                "status": "pass",
                "failures": 0,
                "relation_name": None,
            }
        ]
    }

    # Act
    result = find_failed_tests(run_results, MANIFEST)

    # Assert
    assert result == []


def test_format_quality_report_contains_description_and_links():
    """Wiadomość zawiera datę, opis testu i linki do ofert zbudowane z bk."""
    # Arrange
    problems = [
        {
            "description": "Cena poza zakresem",
            "status": "warn",
            "failures": 2,
            "relation_name": "t1",
        }
    ]
    examples = {"t1": [{"bk": "4abc", "cena": 37786}, {"bk": "4abd", "cena": 50000}]}

    # Act
    result = format_quality_report("2026-10-14", problems, examples)

    # Assert
    assert "2026-10-14" in result
    assert "Cena poza zakresem" in result
    assert "https://www.otodom.pl/pl/oferta/ID4abc" in result
    assert "https://www.otodom.pl/pl/oferta/ID4abd" in result


def test_format_quality_report_over_max_examples():
    """Wiadomość pokazuje co najwyżej max_examples przykładów"""
    # Arrange
    problems = [
        {
            "description": "Cena poza zakresem",
            "status": "warn",
            "failures": 5,
            "relation_name": "t2",
        }
    ]
    examples = {"t2": [{"bk": f"id{i}"} for i in range(5)]}

    # Act
    result = format_quality_report("2026-10-14", problems, examples, max_examples=2)

    # Assert
    assert result.count("otodom.pl") == 2


def test_format_quality_report_without_examples():
    """Problem bez przykładowych wierszy: jest opis, nie ma linków, funkcja się nie wywala."""
    # Arrange
    problems = [
        {
            "description": "not_null_bk",
            "status": "fail",
            "failures": 1,
            "relation_name": "t_brak",
        }
    ]
    examples = {}

    # Act
    result = format_quality_report("2026-10-14", problems, examples)

    # Assert
    assert "not_null_bk" in result
    assert result.count("otodom.pl") == 0


def test_format_quality_report_over_threshold():
    """Zbyt długi raport jest przycinany do limitu Telegrama i kończy się znakiem …"""
    # Arrange
    problems = [
        {
            "description": f"Test nr {i}",
            "status": "warn",
            "failures": 1,
            "relation_name": f"t{i}",
        }
        for i in range(200)
    ]

    # Act
    result = format_quality_report("2026-10-14", problems, {})

    # Assert
    assert len(result) <= MAX_TELEGRAM_LENGTH
    assert result.endswith("…")


def write_artifacts(target_dir: Path, run_results: dict, manifest: dict) -> None:
    target_dir.mkdir()
    (target_dir / "run_results.json").write_text(json.dumps(run_results))
    (target_dir / "manifest.json").write_text(json.dumps(manifest))


STAGING_RUN_RESULTS = {
    "results": [
        {
            "unique_id": "test.a.cena_null",
            "status": "fail",
            "failures": 1,
            "relation_name": "audit.cena_null",
        },
    ]
}
STAGING_MANIFEST = {
    "nodes": {
        "test.a.cena_null": {
            "name": "cena_null",
            "config": {"meta": {"alert": "Brak ceny"}},
        },
    }
}


def test_collect_failed_tests_merges_both_dirs(tmp_path):
    """Problemy z obu katalogów trafiają do wyniku, w kolejności katalogów."""
    # Arrange
    staging_dir = tmp_path / "target_staging"
    main_dir = tmp_path / "target"
    write_artifacts(staging_dir, STAGING_RUN_RESULTS, STAGING_MANIFEST)
    write_artifacts(main_dir, RUN_RESULTS, MANIFEST)

    # Act
    result = collect_failed_tests([staging_dir, main_dir])

    # Assert
    descriptions = [problem["description"] for problem in result]
    assert descriptions == ["Brak ceny", "Cena poza zakresem", "not_null_bk"]


def test_collect_failed_tests_skip_missing_dir(tmp_path, caplog):
    """Katalog bez run_results.json jest pomijany bez błedu"""
    # Arrange
    staging_dir = tmp_path / "target_staging"
    main_dir = tmp_path / "target"
    write_artifacts(staging_dir, STAGING_RUN_RESULTS, STAGING_MANIFEST)

    # Act
    result = collect_failed_tests([staging_dir, main_dir])

    # Assert
    descriptions = [problem["description"] for problem in result]
    assert descriptions == ["Brak ceny"]
    assert str(main_dir / "run_results.json") in caplog.text


def test_collect_failed_tests_without_files(tmp_path):
    """Brak plików we wszystkich katalogach daje pustą listę."""
    # Arrange
    staging_dir = tmp_path / "target_staging"
    main_dir = tmp_path / "target"

    # Act
    result = collect_failed_tests([staging_dir, main_dir])

    # Assert
    assert result == []


def test_find_failed_tests_skips_models():
    """Wyniki modeli (np. po błędzie `dbt run`) są pomijane; raprot dotyczy tylko testów."""
    # Arrange
    run_results = {
        "results": [
            {
                "unique_id": "model.a.gold_x",
                "status": "error",
                "failures": None,
                "relation_name": "gold_x",
            }
        ]
    }

    # Act
    result = find_failed_tests(run_results, MANIFEST)

    # Assert
    assert result == []
