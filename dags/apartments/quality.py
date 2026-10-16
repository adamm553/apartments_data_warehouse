import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

PROBLEMATIC_STATUS = ["warn", "fail", "error"]
MAX_TELEGRAM_LENGTH = 4096
MAX_EXAMPLES = 3


def check_offer_volume(
    today: int, avg_7d: float | None, min_ratio: float = 0.5
) -> None:
    """Sanity check liczby ofert pobranych w danym dniu.

    Porównuje liczbę ofert z dnia runu (`today`) ze średnią dzienną liczbą ofert
    z 7 poprzednich dni (`avg_7d`). Chroni historię SCD2: przy awarii scrapera
    (np. kilkanaście ofert zamiast ~2000) snapshot uznałby brakujące oferty
    za zdjęte z rynku i je zamknął.

    Args:
        today: liczba ofert w bronze z dnia runu (`ds`).
        avg_7d: średnia dzienna liczba ofert z 7 dni przed `ds`; None, gdy brak historii.
        min_ratio: minimalny akceptowany stosunek `today / avg_7d` (domyślnie 0.5).
            Wynik dokładnie na progu jest akceptowany.

    Raises:
        ValueError: gdy `today < min_ratio * avg_7d`. Komunikat zawiera liczbę ofert,
            średnią i próg, bo trafia do alertu na Telegram.

    Przy braku historii (`avg_7d is None`, np. pierwsze dni projektu albo dłuższa
    przerwa) check jest pomijany z ostrzeżeniem w logu.
    """
    if avg_7d is None:
        logger.warning("Brak historii. Check zostaje pominięty.")
        return

    if today < min_ratio * avg_7d:
        raise ValueError(
            f"Sanity check: dziś {today} ofert, średnia z 7 dni {avg_7d:.0f} (próg {min_ratio:.0%}). Możliwa awaria scrapera"
        )

    logger.info(
        f"Dane są w porządku. Dzisiaj -> {today}, średnia z 7 dni -> {avg_7d:.0f}."
    )


def find_failed_tests(run_results: dict, manifest: dict) -> list[dict]:
    """Wybiera z artefaktów dbt testy, które nie przeszły.

    Łączy `run_results.json` (wynik każdego testu) z `manifest.json` (opis testu)
    po `unique_id`. Do wyniku trafiają tylko testy ze statusem z `PROBLEMATIC_STATUS`.
    Wpisy inne niż testy (np. modele po błędzie `dbt run`) są pomijane: ich awarię
    zgłasza `on_failure_callback` taska, a raport dotyczy jakości danych.

    Args:
        run_results: wczytany `target/run_results.json` po `dbt test`.
        manifest: wczytany `target/manifest.json`.

    Returns:
        Lista słowników, po jednym na test z problemem, z kluczami:
        `description` (z `config.meta.alert` testu, a gdy go brak: nazwa testu),
        `status`, `failures` (liczba błędnych wierszy) i `relation_name`
        (tabela z błędnymi wierszami, gdy dbt uruchomiono z `--store-failures`).
        Pusta lista, gdy wszystkie testy przeszły.
    """
    results = []
    for run in run_results["results"]:
        if not run["unique_id"].startswith("test."):
            continue
        if run["status"] not in PROBLEMATIC_STATUS:
            continue
        node = manifest["nodes"][run["unique_id"]]
        description = node["config"]["meta"].get("alert", node["name"])
        results.append(
            {
                "description": description,
                "status": run["status"],
                "failures": run["failures"],
                "relation_name": run["relation_name"],
            }
        )

    return results


def format_quality_report(
    ds: str,
    problems: list[dict],
    examples: dict[str, list[dict]],
    max_examples: int = MAX_EXAMPLES,
) -> str:
    """Zwraca wiadomość zawierającą datę, liczbę problemów, konkretne problemy, ich status oraz liczbę
    konkretnych przypadków.

    Args:
        ds: dzisiejsza data.
        problems: lista słowników zwrócona z funkcji find_failed_tests().
        examples: słownik, którego klucz zawiera bk.
        max_examples: maksymalna liczba wyświetlanych przykładów.

    Returns:
        String, który informuję o liczbie problemów danego dnia, opisie tych problemów
        ich statusie oraz liczbie konkrentych przypadków. Wyświetlane tez są maksymalnie
        3 przykładowe linki dla danego problemu. String moze mieć maksymalnie 4096 znaków.
        Jeśli jest ich za duzo, wiadomość się ucina i na końcu wstawiany jest znak ….
    """
    lines = [f"⚠️ Jakość danych {ds}: {len(problems)} testy z problemami"]

    for problem in problems:
        lines.append(
            f"• {problem['description']} ({problem['status']}, {problem['failures']})"
        )

        rows = examples.get(problem["relation_name"], [])
        for row in rows[:max_examples]:
            if "bk" in row:
                lines.append(f" https://www.otodom.pl/pl/oferta/ID{row['bk']}")

    message = "\n".join(lines)
    if len(message) > MAX_TELEGRAM_LENGTH:
        message = message[: MAX_TELEGRAM_LENGTH - 1] + "…"
    return message


def collect_failed_tests(target_dirs: list[Path]) -> list[dict]:
    """Zbiera problemy z testów dbt z kilku katalogów z artefaktami (`--target-path`).

    Dla każdego katalogu wczytuje `run_results.json` i `manifest.json` z tego samego
    katalogu i przekazuje je do `find_failed_tests`. Katalog bez `run_results.json`
    (np. task z testami nie wykonał się w tym runie) jest pomijany bez błędu.

    Args:
        target_dirs: katalogi z artefaktami dbt, w kolejności, w jakiej problemy
            mają trafić do raportu (np. najpierw testy stagingu, potem pozostałe).

    Returns:
        Połączona lista problemów (format jak w `find_failed_tests`), w kolejności
        katalogów. Pusta lista, gdy nie ma problemów albo żadnych plików.
    """
    problems = []
    for target_dir in target_dirs:
        run_results_path = target_dir / "run_results.json"
        if not run_results_path.exists():
            logger.warning(f"Brak {run_results_path}, pomijam katalog.")
            continue
        run_results = json.loads(run_results_path.read_text())
        manifest = json.loads((target_dir / "manifest.json").read_text())
        problems.extend(find_failed_tests(run_results, manifest))
    return problems
