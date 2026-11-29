# Apartments Data Warehouse

🇵🇱 Polski · [🇬🇧 English](README.en.md)

[![Tests](https://github.com/adamm553/apartments_data_warehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/adamm553/apartments_data_warehouse/actions/workflows/tests.yml)

Pipeline ETL, który codziennie pobiera ogłoszenia sprzedaży mieszkań w pięciu miastach Śląska (Katowice, Sosnowiec, Chorzów, Ruda Śląska, Siemianowice Śląskie) z serwisu Otodom, czyści je i przechowuje z pełną historią zmian. Projekt zbudowany w Apache Airflow (ekstrakcja, parsowanie i czyszczenie w Pythonie) i dbt (historia SCD2 i warstwa gold) w architekturze medalionowej (bronze → silver → gold).

> **Uwaga o scrapingu.** Projekt ma charakter edukacyjny. Scraper pobiera wyniki wyszukiwania raz na dobę, z 5-sekundową przerwą między stronami i ograniczoną liczbą ponowień przy błędach, żeby nie obciążać serwisu. Zebrane dane służą wyłącznie do nauki i nie są publikowane ani udostępniane. Przed uruchomieniem sprawdź regulamin Otodom; korzystasz z kodu na własną odpowiedzialność.

![Dashboard Streamlit: nowe oferty, czas wiszenia i mediana ceny za m² per dzielnica](docs/dashboard.png)

## W skrócie

- **Co robi:** co noc Airflow pobiera kilka tysięcy ofert z pięciu miast, ładuje je do Postgresa (Neon), dbt buduje historię zmian (SCD typu 2) i 7 modeli analitycznych, a po runie na Telegram przychodzą polecane oferty i obniżki cen per miasto.
- **Skala:** ok. 2 miesiące historii (od 02.10.2026), kilka tysięcy ofert z pełną historią wersji, jeden DAG uruchamiany co noc bez ręcznej obsługi.
- **Testy:** `pytest` dla logiki Pythona (scraping, parsowanie, czyszczenie, raporty) w GitHub Actions oraz testy danych dbt jako bramka przed zapisem historii.

### Najciekawsze problemy i jak je rozwiązałem

| Problem | Rozwiązanie |
|---|---|
| Ręcznie pisane SCD2 w SQL-u trzeba było zastąpić dbt bez ryzyka utraty historii. | Obie ścieżki działały równolegle przez kilka dni z testem rekoncyliacji. Rozjazd ujawnił błąd w starej wersji (`UniqueViolation` przy kilku runach jednego dnia), więc przełączenie nastąpiło na danych, a nie na wierze ([Migracje](#migracje)). |
| Niepełne runy scrapera (06–09.10.2026) „zamknęły” w historii ok. 211 ofert, które po 4 dniach wróciły. | Bramka jakości **przed** snapshotem: sanity check liczby ofert i testy stagingu (`dbt_test_staging`) zatrzymują pipeline. W analizach okresy wystawienia skleja technika *gaps and islands* z progiem przerwy wziętym z rozkładu danych ([`gold_offers_with_break`](#gold_offers_with_break-widok-model-dbt)). |
| Parser HTML brał ID oferty z pierwszego linku w karcie, który czasem prowadził do innej oferty (fantomowe klucze). | Test długości klucza na stagingu wykrył problem, a scraper przeszedł z HTML-a na JSON `__NEXT_DATA__` z jednoznacznym ID ([Znane ograniczenia](#znane-ograniczenia-i-plany)). |
| Mediana czasu wiszenia oferty liczona naiwnie jest zaniżona: część ofert nadal wisi, a pierwszy dzień danych to cały rynek, nie nowe oferty. | Cenzurowanie lewo- i prawostronne nazwane wprost i obsłużone w modelach (pierwszy dzień liczony per miasto), a ograniczenia, których nie da się usunąć, opisane przy modelu ([`gold_time_on_market`](#gold_time_on_market-widok-model-dbt)). |
| Ponowny run tego samego dnia dokładał duplikaty do warstwy bronze. | Ładowanie idempotentne: delete-insert dnia w jednej transakcji ([Taski DAG-a](#taski-dag-a-apartment_scrapper)). |
| Dodanie miast: pipeline przechodził na zielono, a jedno miasto miało 0 ofert (Otodom nie podaje tam dzielnic). | Wykryte przez porównanie liczb per miasto, miasto wycofane z opisaną decyzją. Wniosek: globalny sanity check nie widzi awarii małej części danych ([Znane ograniczenia](#znane-ograniczenia-i-plany)). |

### Spis treści

[Architektura](#architektura) · [Stack](#stack) · [Model danych](#model-danych) · [Taski DAG-a](#taski-dag-a-apartment_scrapper) · [Struktura kodu](#struktura-kodu) · [Czyszczenie danych](#czyszczenie-danych-staging) · [Uruchomienie](#uruchomienie) · [Dashboard](#dashboard-streamlit) · [dbt](#dbt) · [Testy](#testy) · [Znane cechy danych](#znane-cechy-danych) · [Znane ograniczenia](#znane-ograniczenia-i-plany) · [Roadmapa](#roadmapa)

## Architektura

```
Otodom (JSON __NEXT_DATA__ w HTML-u strony wyników)
   │  extract_data        scraping kolejnych stron wyników
   ▼
transform_data            parsowanie ofert, deduplikacja
   │
   ▼
apartments_bronze         surowe dane, codzienny snapshot          [load_data]
   │                      sanity check liczby ofert                [sanity_check_bronze]
   ▼
stg_apartments            oczyszczony snapshot z bieżącego dnia     [create_staging_table]
   │                      testy stagingu (zakresy, % NULL) = bramka [dbt_test_staging]
   ▼  ───────────────────────────── dbt ─────────────────────────────
apartments_silver         historia ofert (SCD2, snapshot dbt)       [dbt_snapshot]
   │
   ├──▶ gold_new_offers_by_district   nowe oferty per miasto, dzielnica i dzień [dbt_run]
   ├──▶ gold_recommended_offers       nowe oferty spełniające kryteria     [dbt_run]
   ├──▶ gold_price_changes            zmiany cen ofert                     [dbt_run]
   ├──▶ gold_median_price_by_district mediana ceny za m² per miasto/dzielnica/dzień [dbt_run]
   ├──▶ gold_time_on_market           mediana czasu wiszenia per dzielnica [dbt_run]
   └──▶ gold_offers_with_break        okresy wystawienia ofert („wyspy”)   [dbt_run]
          └──▶ gold_market_flow       dzienne wejścia/zejścia ofert i saldo [dbt_run]
   │
   ▼
testy danych dbt                                                      [dbt_test]
   ├──▶ raport jakości na Telegram                                    [report_data_quality]
   ├──▶ polecane oferty na Telegram                                   [send_recommendations]
   └──▶ dzisiejsze obniżki cen na Telegram                            [send_price_drops]
```

Python w Airflow pobiera, parsuje, czyści i ładuje dane do bronze i stagingu. Wszystko od stagingu w górę (historia i gold) buduje dbt. `send_recommendations` tylko czyta gotowy model `gold_recommended_offers`.

**Historia migracji na dbt:** do 15.10.2026 silver i gold były budowane ręcznym SQL-em (`process_silver_layer`, `process_gold_layer`). Od 13.10 obie ścieżki działały równolegle z testem rekoncyliacji; rozjazd wykrył, że ręczne SCD2 gubi zmiany przy kilku runach z tym samym `ds` (błąd `UniqueViolation`), a dbt zapisuje je poprawnie, więc 15.10 przełączono pipeline na dbt (szczegóły: sekcja „dbt → Migracje”).

Między `load_data` a stagingiem działa `sanity_check_bronze`, który zatrzymuje pipeline przy podejrzanie małej liczbie ofert.

Na Telegram trafiają cztery rodzaje wiadomości. Polecane oferty i obniżki (również komunikaty „brak”) idą do odbiorców z Variable `telegram_offers_chat_ids`, a raport jakości i status DAG-a tylko na `telegram_id`:
- **polecane oferty**: osobna wiadomość dla każdego miasta z `CITIES`, do 10 nowych ofert z danego dnia spełniających kryteria (dzielnica + link),
- **obniżki cen**: osobna wiadomość dla każdego miasta z `CITIES`, do 10 największych procentowo obniżek z danego dnia (dzielnica, stara → nowa cena, procent, link), z modelu `gold_price_changes`; przy braku obniżek komunikat „Brak obniżek”,
- **raport jakości danych**: testy dbt z ostrzeżeniami lub błędami, z linkami do przykładowych ofert (task `report_data_quality`, tylko gdy coś nie przeszło),
- **status DAG-a**: sukces z liczbą ofert i średnią z 7 dni (callback DAG-a) albo porażka konkretnego taska z jego nazwą i treścią wyjątku (callback taska w `default_args`, wysyłany po ostatniej nieudanej próbie).

## Stack

| Element | Technologia |
|---|---|
| Orkiestracja | Apache Airflow 2.10 (Docker Compose, CeleryExecutor) |
| Baza danych | PostgreSQL w chmurze ([Neon](https://neon.com)) |
| Scraping | `requests`, `BeautifulSoup` |
| Transformacje | `pandas` (staging), dbt Core + `dbt_utils` (silver, gold, testy danych) |
| Powiadomienia | Telegram Bot API |
| Dashboard | Streamlit (lokalnie, rola bazy tylko do odczytu) |

## Model danych

### `apartments_bronze`
Codzienny snapshot ofert w surowej postaci (wszystkie kolumny jako tekst).
- Klucz unikalny: `(bk, data_dodania)`. Ponowne uruchomienie tego samego dnia zastępuje wiersze z tego dnia (delete-insert w transakcji, task `load_data`), a nie tworzy duplikatów.

### `stg_apartments`
Tabela robocza: oczyszczony snapshot **tylko z bieżącego runu** (typy liczbowe, filtr na miasta z `CITIES`). Nadpisywana przy każdym uruchomieniu.

### `apartments_silver` (SCD typu 2, snapshot dbt)
Historia ofert budowana przez `dbt snapshot`. Każda zmiana danych oferty tworzy nową wersję wiersza.

| Kolumna | Znaczenie |
|---|---|
| `bk` | ID oferty z Otodom (business key) |
| kolumny danych | `tytul`, `cena`, `pokoje`, `powierzchnia`, `ulica`, `dzielnica`, `miasto`, `piętro` (jak w `stg_apartments`) |
| `dbt_valid_from` | początek obowiązywania wersji: data logiczna runu (`ds`) jako `timestamp` |
| `dbt_valid_to` | koniec obowiązywania (wyłącznie). `9999-12-31` oznacza wersję aktualną |
| `dbt_scd_id`, `dbt_updated_at` | kolumny techniczne dbt (identyfikator wersji, moment jej zarejestrowania) |

Przedziały ważności są półotwarte: `[dbt_valid_from, dbt_valid_to)`. Oferty, które zniknęły ze stagingu, są zamykane (`hard_deletes: invalidate`). Unikalność wersji aktualnej pilnują testy dbt.

Aktualny stan rynku: `SELECT * FROM apartments_silver WHERE dbt_valid_to = '9999-12-31';`

Poprzednia, ręczna historia jest zachowana jako tabela `apartments_silver_legacy` (kolumny `valid_from`/`valid_to`, typ `date`), nieaktualizowana od 15.10.2026.

### `gold_new_offers_by_district` (widok, model dbt)
Liczba ofert, które pojawiły się po raz pierwszy, w podziale na miasto, dzielnicę i dzień. Jeden wiersz = jedna trójka (`miasto`, `dzielnica`, `najst_data`), sprawdzana testem `unique_combination_of_columns`.

### `gold_recommended_offers` (widok, model dbt)
Nowe oferty, których aktualna wersja jest nadal pierwszą wersją (niezmienione od pojawienia się) i spełnia kryteria wyszukiwania. Kryteria są zmiennymi dbt (`vars` w `dbt_project.yml`, sekcja „dbt → Struktura”).

Kolumny: `bk`, `tytul`, `cena`, `powierzchnia`, `miasto`, `dzielnica`, `pierwsza_data_dodania`. Dzielnice są zmienną per miasto, a warunek porównuje pary: `(miasto, dzielnica) in (('Katowice', 'Dąb'), ...)`, generowane pętlą Jinja (`{% do pary.append(...) %}` i `join`, żeby przecinki były tylko między parami). Dzięki temu dzielnica o tej samej nazwie w innym mieście nie trafi do rekomendacji. Widok **nie filtruje po dacie**: filtr `pierwsza_data_dodania = ds` nakłada task `send_recommendations`.

### `gold_price_changes` (widok, model dbt)
Jeden wiersz = jedna zmiana ceny oferty (klucz: `bk` + `data_zmiany`; ta sama oferta może mieć kilka zmian). Liczony z historii `apartments_silver` funkcją okna `lag(cena) over (partition by bk order by dbt_valid_from, dbt_valid_to)`: każda wersja oferty jest porównywana z poprzednią wersją tej samej oferty. `dbt_valid_to` rozstrzyga remis przy wersjach o zerowej długości (dwie wersje z tym samym `dbt_valid_from`, np. po dwóch runach tego samego dnia): wersja `[d, d)` była wcześniejsza. Bez tego Postgres może ułożyć remisujące wiersze w dowolnej kolejności i zwrócić fałszywe zmiany (np. 615 → 650 → 615 tego samego dnia); tak test `unique_combination_of_columns` wykrył błąd 24.10.2026. Kolumna `miasto` (od 15.11.2026) pozwala wysyłać obniżki osobno dla każdego miasta; dodana bez zmiany wierszy (EXCEPT w obie strony na pozostałych kolumnach pusty, liczby równe, 0 wierszy bez miasta).

Kolumny: `bk`, `tytul`, `dzielnica`, `data_zmiany` (`dbt_valid_from` wersji z nową ceną), `cena` (po zmianie), `poprzednia_cena`, `roznica_cen`, `roznica_cen_procentowo`.

Reguły:
- pominięte fantomowe klucze (`length(bk) <> 5`, patrz „Znane ograniczenia”): dawały fałszywe „zmiany” (13 na 5 kluczach),
- pominięte przejścia z/na „zapytaj o cenę” (`NULL`) i pierwsza wersja oferty (brak poprzedniej ceny),
- wersje powstałe z innych powodów (zmiana tytułu, zniknięcie i powrót oferty) nie są zmianami ceny i nie trafiają do modelu,
- zmiany o 1 zł zostają: to realne obniżki (np. 400 000 → 399 999), nie artefakty.

Widok **nie filtruje po dacie**: trzyma całą historię zmian, a raporty filtrują po `data_zmiany`. Testy: `unique_combination_of_columns` (`bk`, `data_zmiany`), `expression_is_true` (`cena <> poprzednia_cena`), `not_null` na kluczu i cenach. Stan na 23.10.2026: 309 zmian w 277 ofertach, 74% to obniżki, średnio -1,63%.

### `gold_median_price_by_district` (widok, model dbt)
Mediana ceny za m² w każdej dzielnicy w każdym dniu historii. Jeden wiersz = jedna trójka (`dzien`, `miasto`, `dzielnica`): nazwy dzielnic mogą się powtarzać w różnych miastach, więc miasto jest częścią klucza (także w teście `unique_combination_of_columns`).

Stan rynku z dnia D to zapytanie **„as of”** (*point-in-time*) na SCD2: wersje ofert, dla których `dbt_valid_from <= D` i `dbt_valid_to > D`. Przedziały są półotwarte, więc w dniu zmiany ceny obowiązuje tylko nowa wersja i każda oferta liczy się w danym dniu najwyżej raz. Dni pochodzą z kalendarza (`generate_series`) od pierwszego do ostatniego `dbt_valid_from` w silverze, a każdy dzień jest łączony z wersjami nierównościami (*range join*). Koniec kalendarza to dzień ostatniego runu, a nie `current_date`: rano przed nocnym runem model nie pokazuje dnia, którego pipeline jeszcze nie widział.

Kolumny: `dzien`, `miasto`, `dzielnica`, `liczba_ofert` (oferty obowiązujące w danym dniu, także bez ceny), `mediana_ceny_m2` (`percentile_cont(0.5)`, zaokrąglona do złotych).

Reguły:
- mediana zamiast średniej, bo jest odporna na wartości odstające (udziały w mieszkaniach, całe budynki),
- oferty bez ceny (`NULL`) nie wchodzą do mediany; `nullif(powierzchnia, 0)` chroni przed błędem dzielenia przez zero,
- pominięte fantomowe klucze (`length(bk) <> 5`), jak w `gold_price_changes`,
- dzielnice z liczbą ofert poniżej zmiennej dbt `median_min_offers` (domyślnie 10) w danym dniu są pomijane: mała próba daje niestabilną medianę. Dzielnica blisko progu może więc pojawiać się i znikać z serii.

Weryfikacja (27.10.2026): wiersze dla 20.10 zgodne z ręcznym zapytaniem w Neonie (różnice o 1 ofertę w trzech dzielnicach to odfiltrowane fantomy), brak duplikatów (`dzien`, `dzielnica`), historia od 02.10 (wersje przeniesione migracją 001). Mediany z początku października liczone są na niepełnych danych (dawny scraper kończył na ok. 35-43 stronie, patrz „Znane ograniczenia”), więc liczba ofert jest wtedy zaniżona.

Testy: `unique_combination_of_columns` (`dzien`, `dzielnica`), `not_null` na wszystkich kolumnach.

### `gold_time_on_market` (widok, model dbt)
Mediana czasu wiszenia oferty (w dniach) per miasto i dzielnica. Jeden wiersz = jedna para (`miasto`, `dzielnica`).

Liczony w dwóch krokach: najpierw jeden wiersz na ofertę (`group by bk`), potem mediana per dzielnica. Czas wiszenia oferty to ostatni `dbt_valid_to` minus pierwszy `dbt_valid_from` (jako daty). Oferta, która na jedną noc zniknęła ze scrapowania i wróciła, liczy się więc jako jedno ciągłe wiszenie. Minimum to 1 dzień, bo snapshot (`hard_deletes: invalidate`) zamyka ofertę najwcześniej w następnym runie.

Kolumny: `miasto`, `dzielnica`, `mediana_wiszenia_ofert` (`percentile_cont(0.5)`, możliwe połówki), `liczba_ofert` (zamknięte oferty, z których liczona jest mediana).

Reguły:
- tylko oferty **zamknięte** (żadna wersja nie ma `dbt_valid_to` = 9999-12-31; warunek na poziomie oferty w `having`, a nie wersji, bo oferta, która zniknęła i wróciła, ma zamkniętą wersję, a wciąż wisi). Czasu aktywnych ofert nie znamy (dane *cenzurowane prawostronnie*). Zamknięte są dziś oferty, które zniknęły w trakcie zebranej historii, czyli te szybsze, więc mediana jest zaniżona (*selection bias*) i będzie rosła z długością historii,
- pominięte oferty widoczne od **pierwszego dnia danych ich miasta** (CTE `start_miasta`: `min(dbt_valid_from)::date` per `miasto`; Katowice 02.10.2026, ok. 2000 ofert): to stan rynku w dniu startu scrapowania, a nie nowe oferty. Ich prawdziwy początek jest nieznany (dane *cenzurowane lewostronnie*), więc czas byłby zaniżony. Warunek na poziomie oferty (`min(dbt_valid_from)` po `group by bk`, porównany po joinie z `start_miasta`), bo filtr na wersjach przepuszczałby późniejsze wersje takich ofert. Pierwszy dzień liczony **per miasto**, a nie globalnie: miasto dodane później (Sosnowiec) ma własny pełny load, który przy globalnym minimum trafiłby do mediany i ją zaniżył. Weryfikacja (13.11.2026): przy samych Katowicach wynik identyczny ze starą wersją (EXCEPT w obie strony, 17 = 17 wierszy). Poprawność dla nowego miasta wynika z konstrukcji warunku (pierwszy dzień liczony per `miasto`); pierwsze zamknięte oferty Sosnowca pojawią się w widoku dopiero po kilku tygodniach,
- `miasto` i `dzielnica` z `max()` po wersjach oferty: 23 oferty (28.10.2026) zmieniły dzielnicę między wersjami, a grupowanie po niej na poziomie oferty pocięłoby je na kawałki z zaniżonym czasem,
- pominięte fantomowe klucze (`length(bk) <> 5`), jak w pozostałych modelach na historii: 17 zamkniętych fantomów, każdy z czasem 1 dnia, zaniżało mediany,
- dzielnice z liczbą zamkniętych ofert poniżej zmiennej dbt `time_on_market_min_offers` (domyślnie 10) są pomijane. Próg jest osobny od `median_min_offers`, bo zamkniętych ofert przybywa z czasem i ten próg warto będzie podnosić niezależnie.

Weryfikacja (28.10.2026): 494 zamknięte oferty przed filtrem fantomów (`count(*) = count(distinct bk)`, czyli jedna oferta na wiersz), czas 1-24 dni; po filtrach 14 dzielnic, 459 ofert, mediany 3-13 dni.

Testy: `unique_combination_of_columns` (`miasto`, `dzielnica`), `not_null` na wszystkich kolumnach.

### `gold_offers_with_break` (widok, model dbt)
Okresy wystawienia ofert („wyspy”) sklejone z wersji SCD2. Jeden wiersz = jedna wyspa jednej oferty (`bk`, `numer_wyspy`). Oferta bez przerw ma jedną wyspę; każda kolejna to powrót oferty po nieobecności dłuższej niż zmienna dbt `gap_max_days` (domyślnie 4 dni).

Technika *gaps and islands*, w czterech krokach (CTE):
1. `wersje`: dla każdej wersji najpóźniejszy `dbt_valid_to` spośród **wszystkich** wcześniejszych wersji oferty (`max(...) over (... rows between unbounded preceding and 1 preceding)`),
2. `flagi`: `nowa_wyspa = 1`, gdy to pierwsza wersja albo przerwa od tego końca jest większa niż `gap_max_days`,
3. `wyspy`: suma narastająca flag (`sum(nowa_wyspa) over (partition by bk order by dbt_valid_from)`) = numer wyspy,
4. `wyspy_zwiniete` i `przerwy`: `group by bk, numer_wyspy` z `min`/`max` dat, potem `lag` na wyspach daje przerwę przed każdą wyspą.

Kolumny: `bk`, `numer_wyspy` (od 1), `poczatek_wyspy`, `koniec_wyspy` (`NULL` dla aktywnej), `dlugosc_wyspy` (dni, `NULL` dla aktywnej), `przerwa` (dni nieobecności **przed** wyspą, `NULL` dla pierwszej), `czy_aktywna`.

Decyzje:
- próg 4 dni z rozkładu przerw: 1-4 dni to ok. 1865 przerw, dłuższe już tylko pojedyncze dziesiątki na długość (*elbow*). Krótsze nieobecności to głównie braki w scrapowaniu, m.in. incydent 06-09.10 (przerwa 4 dni, patrz „Znane ograniczenia”), więc próg obejmuje go bez osobnej reguły,
- nie `lag(dbt_valid_to)` w kroku 1: silver ma wersje z tym samym `dbt_valid_from` (11 wersji 0-dniowych, `dbt_valid_from = dbt_valid_to`), a przy remisie w `order by` kolejność wierszy jest niedeterministyczna. Dla `4Abhw` (wersje 22-26.10 i 22-22.10, potem 27.10) `lag` brał raz 26.10, raz 22.10 i ta sama wyspa raz była jedna, raz pocięta na dwie. Maksimum ze wszystkich poprzedników nie zależy od kolejności,
- koniec aktywnej wyspy to `NULL`, a nie wartownik snapshotu 9999-12-31: `avg()` i `percentile_cont()` pomijają `NULL`, a `9999` liczyłyby jako tysiące lat. Status niesie `czy_aktywna`,
- pominięte fantomowe klucze (`length(bk) <> 5`),
- oferty z pierwszego dnia danych (02.10.2026) zostają, ale początek ich pierwszej wyspy to start scrapowania, a nie wystawienia (dane *cenzurowane lewostronnie*).

Weryfikacja (30.10.2026, w Neonie przed przeniesieniem do dbt): 4181 wysp = suma flag `nowa_wyspa` (*reconciliation*), 3716 ofert = liczba wysp z `przerwa is null`, `min(przerwa) = 5`; 465 powrotów ofert po przerwie. Mutation test (02.11.2026): `lag` z wymuszonym „pechowym” rozstrzygnięciem remisu (`order by dbt_valid_from, dbt_valid_to desc`) wywala test przerwy; zwykły `lag` przeszedł testy, bo remis ułożył się akurat szczęśliwie.

Testy: `unique_combination_of_columns` (`bk`, `numer_wyspy`), `expression_is_true`: `przerwa is null or przerwa > gap_max_days` (łapie wyspy pocięte za drobno), `(przerwa is null) = (numer_wyspy = 1)`, `czy_aktywna = (koniec_wyspy is null)`; `not_null` na `bk`, `numer_wyspy`, `poczatek_wyspy`, `czy_aktywna`.

### `gold_market_flow` (widok, model dbt)
Dzienny przepływ ofert: ile weszło na rynek, ile zeszło i saldo. Jeden wiersz = jedna trójka (`miasto`, `dzielnica`, `dzien`), w której było co najmniej jedno zdarzenie. Model czyta `gold_offers_with_break` (wyspy) i `apartments_silver` (miasto, dzielnica, pierwszy dzień miasta).

Kolumny: `miasto`, `dzielnica`, `dzien`, `nowe`, `znikniete`, `saldo` (`nowe - znikniete`).

Budowa (CTE):
1. `miasta`: jeden wiersz na ofertę (`group by bk`, `max(miasto)`, `max(dzielnica)`). Join wysp bezpośrednio z silverem rozmnożyłby wiersze (*fan-out*: wiele wersji na ofertę),
2. `start_miasta`: pierwszy dzień danych per miasto (wzorzec z `gold_time_on_market`),
3. `nowe`: wyspy per `poczatek_wyspy`, bez pierwszego dnia miasta; bez filtra `czy_aktywna` (trwająca wyspa też już weszła na rynek, a filtr zostawiłby tylko oferty, które zdążyły zniknąć),
4. `znikniete`: zakończone wyspy (`not czy_aktywna`) per `koniec_wyspy`,
5. `full outer join` po trzech kolumnach ziarna, klucze i liczby w `coalesce`: dzień z samymi zniknięciami (albo samymi wejściami) nie może wypaść, a brakująca strona ma być zerem, a nie `NULL` (inaczej `saldo` byłoby `NULL`).

Decyzje:
- **obie strony per wyspa:** powrót oferty po przerwie dłuższej niż `gap_max_days` to „wejście”, a każda zakończona wyspa to „zejście”. Gdyby nowe liczyć jak w `gold_new_offers_by_district` (tylko pierwsze pojawienie się oferty), a zniknięcia per wyspa, saldo byłoby systematycznie zaniżone,
- **zniknięcia z wysp, nie z `dbt_valid_to`:** w silver wersja zamyka się też przy zmianie ceny czy tytułu. Sprawdzenie (21.11.2026): 2929 z 9252 zamkniętych wersji (32%) należało do ofert, które dalej wiszą,
- **pierwszy dzień miasta wycięty** po stronie wejść (Katowice 02.10.2026: ok. 2100 „nowych” wobec typowych 50-100 dziennie; dane *cenzurowane lewostronnie*). Po stronie zniknięć nic nie trzeba wycinać: pierwszego dnia nic nie może zniknąć.

Ograniczenia (świadomie niezrobione):
- **ostatnie dni** (*right censoring*): oferta zgubiona w ostatnim runie liczy się jako zniknięta, dopóki nie wróci; po powrocie w ciągu `gap_max_days` jej wyspa się sklei i zniknięcie zniknie z modelu. Liczby z ostatnich ~4 dni są więc zawyżone (21.11.2026: Katowice średnio ok. 108 zniknięć w ostatnich 4 dniach wobec ok. 81 w całej historii). Możliwa poprawka: pomijać zniknięcia z dni późniejszych niż ostatni dzień danych minus `gap_max_days`,
- **dni bez zdarzeń nie mają wierszy**, w tym dni bez runu scrapera (17-18.10 i 21.10.2026): zniknięcia z tych dni trafiają do pierwszego runu po przerwie, a wykres liniowy połączy sąsiednie dni prostą. Możliwa poprawka: kalendarz z `generate_series` (jak w `gold_median_price_by_district`),
- w małych dzielnicach to 0-2 zdarzeń dziennie, więc dzienne saldo per dzielnica jest szumem; czytelniejsze jest zsumowanie do miasta albo średnia krocząca (np. 7 dni) po stronie dashboardu.

Weryfikacja (21.11.2026, w Neonie przed przeniesieniem do dbt): suma zniknięć z wysp mniejsza niż liczba zamkniętych wersji nieaktywnych ofert (6323), zgodnie z tym, że wyspa skleja jedną lub więcej wersji.

Testy: `unique_combination_of_columns` (`miasto`, `dzielnica`, `dzien`), `expression_is_true`: `nowe + znikniete > 0` (wiersz powstaje tylko ze zdarzenia), `not_null` na wszystkich kolumnach.

## Taski DAG-a `apartment_scrapper`

| Task | Opis |
|---|---|
| `extract_data` | Wywołuje `scraping.fetch_offers()`. Zwraca (XCom `return_value`) listę odchudzonych ogłoszeń z JSON-a `__NEXT_DATA__` (tylko pola potrzebne parserowi; ok. 2600 na run, razem z inwestycjami i duplikatami), a liczbę unikalnych mieszkań zapisuje do XCom pod kluczem `offer_count`. `execution_timeout` 30 min (normalnie ok. 13 min: ok. 6,4 s na stronę wyników, w tym 5 s celowej przerwy `PAGE_PAUSE`; Katowice 80 stron, Sosnowiec 16, Chorzów 8, Ruda Śląska 7, Siemianowice Śląskie 4, razem ok. 115 stron ≈ 12,3 min. Limit to ok. 2,4× oczekiwanego czasu: zapas na wolne odpowiedzi i ponowienia, a zawieszony run nie wisi dłużej niż trzeba. Starcza na ok. 280 stron; przy kolejnych miastach przeliczyć), ustawiony w `default_args` dla wszystkich tasków: zawieszony task kończy się czytelnym timeoutem. |
| `transform_data` | Wywołuje `parsing.parse_listing_items(listings, ds)`: zamienia ogłoszenia na słowniki w formacie dawnego parsera HTML (te same klucze i kolejność), pomija inwestycje, ogłoszenia bez dzielnicy lub miasta i duplikaty. Wartości zostają surowe (np. liczby z JSON-a, „Brak danych” przy braku piętra) — konwersja typów dzieje się w `create_staging_table`. |
| `load_data` | Zapisuje oferty z dnia `ds` do `apartments_bronze` **idempotentnie**: `loading.offers_to_bronze_rows` buduje krotki po nazwach kluczy, a `loading.replace_bronze_day` w jednej transakcji usuwa wszystkie wiersze z `data_dodania = ds` i wstawia nowe (delete-insert). Ponowny run tego samego dnia (np. *Clear* albo ręczne uruchomienie) zastępuje dane zamiast je dokładać; awaria w trakcie wycofuje całą transakcję. Wcześniej (do 23.10.2026) upsert po `bk` + data zostawiał w bronze wiersze z poprzednich runów tego samego dnia. |
| `sanity_check_bronze` | Sanity check liczby ofert: porównuje liczbę ofert w bronze z dnia `ds` ze średnią dzienną z 7 poprzednich dni (`sql/bronze_volume_check.sql` + `quality.check_offer_volume`). Poniżej 50% średniej rzuca `ValueError` i zatrzymuje cały dalszy pipeline (staging i dbt), żeby awaria scrapera nie zamknęła ofert w historii SCD2. Brak historii z 7 dni = check pominięty z ostrzeżeniem. |
| `create_staging_table` | Czyta snapshot z bieżącego dnia z bronze, wywołuje `cleansing.clean_offers(df)` (filtry + konwersja typów) i zapisuje wynik do `stg_apartments`. |
| `dbt_deps` | `dbt deps`: pobiera paczki dbt (`dbt_utils`) według `package-lock.yml`. |
| `dbt_test_staging` | `dbt test --store-failures --select source:otodom.stg_apartments --target-path target_staging`: testy stagingu (zakresy, procent `NULL`) **przed** snapshotem. Błąd (`error`) zatrzymuje snapshot, żeby złe dane nie trafiły do historii SCD2. Na początku usuwa stare `run_results.json` z obu katalogów artefaktów, żeby raport jakości nie przeczytał wyników z poprzedniego runu. Artefakty zapisuje do osobnego katalogu `dbt/target_staging/`, bo każda komenda dbt nadpisuje `run_results.json`. |
| `dbt_snapshot` | `dbt snapshot --vars 'run_date: {{ ds }}'`: aktualizuje historię `apartments_silver`, z datą logiczną runu jako `dbt_valid_from`. |
| `dbt_run` | `dbt run`: buduje modele gold (`gold_new_offers_by_district`, `gold_recommended_offers`, `gold_price_changes`, `gold_median_price_by_district`, `gold_time_on_market`, `gold_offers_with_break`, `gold_market_flow`). |
| `dbt_test` | `dbt test --store-failures --exclude source:otodom.stg_apartments`: pozostałe testy danych (snapshot, gold); testy stagingu wykonał już `dbt_test_staging`. Błędne wiersze trafiają do schematu `public_dbt_test__audit`. |
| `send_recommendations` | Po `dbt_test` (przy błędzie testów rekomendacje nie są wysyłane, raport jakości tak): dla każdego miasta z `CITIES` (pętla po `CITIES.values()`; hook i tekst zapytania tworzone raz przed pętlą, w pętli zmieniają się tylko parametry) pobiera z modelu `gold_recommended_offers` oferty z dnia `ds` i tego miasta (`AND miasto = %(miasto)s`, 10 z najniższą ceną za m²), formatuje je funkcją `reports.format_recommendations` i wysyła osobną wiadomość. `LIMIT` per miasto, a nie wspólny: przy wspólnym limicie większe miasto (Katowice) wypychałoby mniejsze (*starvation*). Gdy brak ofert w mieście, wysyła komunikat „Brak polecanych ofert … dla miasta …”. |
| `send_price_drops` | Po `dbt_test`, równolegle z `send_recommendations` (przy błędzie testów nie jest wysyłany: błędny test gold może oznaczać błędne dane w `gold_price_changes`): dla każdego miasta z `CITIES` (ten sam wzorzec pętli co `send_recommendations`) pobiera z `gold_price_changes` obniżki z dnia `ds` (`roznica_cen_procentowo < 0`, `AND miasto = %(miasto)s`, 10 największych procentowo), formatuje je funkcją `reports.format_price_drops` i wysyła osobną wiadomość na miasto. |
| `report_data_quality` | Po `dbt_test` (`trigger_rule="all_done"`, więc także gdy testy padną): zbiera wyniki testów z `dbt/target_staging/` i `dbt/target/` (`quality.collect_failed_tests`; katalog bez `run_results.json` pomija z ostrzeżeniem w logu), wybiera testy `warn`/`fail`/`error`, pobiera do 3 błędnych wierszy z tabel `--store-failures` i wysyła na Telegram raport z opisami (`meta.alert` testu) i linkami do ofert (`quality.format_quality_report`). Gdy wszystkie testy przeszły, nic nie wysyła. |

## DAG `maintenance` (sprzątanie)

Osobny DAG operacyjny (codziennie, `tags=["maintenance"]`), niezależny od `apartment_scrapper`. Przy porażce wysyła alert przez `notify_task_failure`.

| Task | Opis |
|---|---|
| `cleanup_logs` | Usuwa pliki `*.log` z `/opt/airflow/logs` starsze niż `DAYS` (14) dni (`find ... -mtime +14 -print -delete`: każdy usuwany plik jest wypisany w logu taska), potem puste katalogi po starych runach. Reguła wiekowa nie dotyka logów działających tasków (są świeżo modyfikowane), więc DAG nie musi być koordynowany z innymi. |
| `cleanup_metadata_db` | `airflow db clean --clean-before-timestamp {{ macros.ds_add(ds, -14) }} --yes`: usuwa z bazy metadanych Airflow historię runów, tasków i XCom starszą niż 14 dni. |

Uwaga: nowe DAG-i są domyślnie wstrzymane (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'`), więc `maintenance` trzeba raz włączyć w UI. Sprawdzenie pojedynczego taska bez uruchamiania całego DAG-a: `docker compose exec airflow-worker airflow tasks test maintenance cleanup_logs <data>`.

## Struktura kodu

```
dags/
├── apartment_scrapper.py     definicja DAG-a; taski to cienkie warstwy wywołujące moduły
└── apartments/               logika biznesowa, niezależna od Airflow (poza notifications)
    ├── config.py             konfiguracja wspólna dla modułów (lista miast CITIES)
    ├── scraping.py           pobieranie stron wyników z Otodom
    ├── notifications.py      wiadomości na Telegram, callbacki DAG-a
    ├── parsing.py            parsowanie ogłoszeń z JSON-a __NEXT_DATA__ do słowników (surowe wartości)
    ├── cleansing.py          czyszczenie danych do stagingu (tekst → liczby)
    ├── quality.py            checki jakości danych (sanity check liczby ofert)
    ├── reports.py            treść wiadomości z raportami ofert na Telegram (obniżki cen, polecane oferty)
    ├── loading.py            idempotentny zapis do bronze (delete-insert w transakcji)
    ├── sql_loader.py         wczytywanie zapytań z katalogu sql/
    └── sql/                  zapytania SQL warstwy bronze
        ├── bronze_create.sql
        ├── bronze_delete_day.sql
        ├── bronze_insert.sql
        └── bronze_volume_check.sql
dbt/                          projekt dbt: snapshot silver, modele gold, testy danych, migracje
dashboard/                    dashboard Streamlit na warstwie gold (sekcja „Dashboard”)
```

Zasada podziału: moduły w `apartments/` nie importują Airflow (wyjątek: `notifications.py`, który czyta Airflow Variables). Taski w DAG-u tylko wywołują funkcje z modułów i obsługują XCom. Dzięki temu logikę można uruchomić i przetestować w zwykłym Pythonie, np.:

```bash
cd dags && python3 -c "from apartments.scraping import fetch_offers; html, n = fetch_offers(max_pages=1); print(n, len(html))"
```

### `apartments/config.py`

Konfiguracja wspólna dla kilku modułów; niczego nie importuje, żeby `cleansing.py` nie zależał od scrapera.

| Element | Opis |
|---|---|
| `CITIES` | Miasta do pobrania (obecnie Katowice, Sosnowiec, Ruda Śląska, Siemianowice Śląskie, Chorzów): klucz to fragment ścieżki w URL Otodom (`katowice`; scraper wstawia go jako powiat, gminę i miasto: `slaskie/{city}/{city}/{city}`, więc wzorzec działa tylko dla miast na prawach powiatu; dlatego pominięto np. Mikołów, który leży w powiecie mikołowskim), wartość to nazwa miasta w danych (`miasto` z `__NEXT_DATA__`, `Katowice`). Scraper iteruje po kluczach, `clean_offers` filtruje po wartościach. Dodanie miasta = jedna linia; obie formy trzeba sprawdzić na Otodom, bo literówka w nazwie po cichu odfiltruje wszystkie oferty miasta. |

### `apartments/scraping.py`

| Element | Opis |
|---|---|
| `HEADERS`, `MAX_PAGES`, `BASE_URL` | Stałe: nagłówki HTTP (User-Agent przeglądarki), limit stron (150), bazowy URL wyników Otodom. |
| `PAGE_PAUSE` | Przerwa przed każdym żądaniem (5 s), żeby nie obciążać Otodom. |
| `fetch_page(session, page, city) -> str` | Jedno żądanie: przerwa `PAGE_PAUSE`, GET strony `page` wyników dla miasta `city` (klucz z `CITIES`), `raise_for_status()`, zwraca HTML. Ponawianie przy timeoutach i 429/5xx zapewnia sesja z `build_session()`. |
| `build_session() -> requests.Session` | Sesja HTTP z ponawianiem (`urllib3.Retry` przez `HTTPAdapter`): do 3 ponowień z przerwami 2/4/8 s przy timeoucie, błędzie połączenia i odpowiedziach `408`/`429`/`5xx` (przy `429`/`503` respektuje nagłówek `Retry-After`). `403` i `404` nie są ponawiane. Dzięki temu chwilowy timeout nie przerywa całego scrapingu (retry Airflow zaczynałby od strony 1). |
| `fetch_offers(max_pages=MAX_PAGES, session=None) -> tuple[list[dict], int]` | Dla każdego miasta z `CITIES` (jedna wspólna sesja) pobiera stronę 1, odczytuje z niej paginację (`parsing.get_pagination`) i pobiera strony `1..totalPages` (najwyżej `max_pages`, z ostrzeżeniem przy przycięciu). Z każdej strony bierze ogłoszenia z JSON-a `__NEXT_DATA__` (`parsing.get_listing_items`) i odchudza je (`parsing.slim_listing_item`). Strony z małą liczbą ogłoszeń są przyjmowane (Otodom zwraca je czasem w środku wyników). Strona bez `__NEXT_DATA__` przerywa scraping `ValueError` z numerem strony i miastem (oryginalny wyjątek dołączony przez `raise ... from`). Po każdym mieście loguje liczbę jego unikalnych mieszkań i, jeśli Otodom podał `totalItems`, ich procent; na końcu sumę. Zwraca krotkę: odchudzone ogłoszenia ze wszystkich miast w **jednej** liście (także inwestycje i duplikaty, również między miastami, bo wyniki Otodom dla miasta zawierają czasem oferty z sąsiednich; usuwa je `parse_listing_items`) oraz liczbę unikalnych mieszkań (`estate == FLAT`) łącznie. Pokryty testami w `tests/test_scraping.py` (fałszywa sesja zamiast sieci). |

### `apartments/parsing.py`

Używany przez `scraping.py` (liczba stron z `__NEXT_DATA__`, ID ofert na stronie) i przez task `transform_data`. Nie importuje Airflow; pokryty testami w `tests/test_parsing.py`.

| Funkcja | Opis |
|---|---|
| `get_pagination(html) -> dict` | Zwraca słownik `pagination` z JSON-a `__NEXT_DATA__` (`totalPages`, `totalItems`, ...). Rzuca `ValueError`, gdy tagu nie ma. |
| `get_listing_items(html) -> list[dict]` | Lista ogłoszeń (`searchAds.items`) z `__NEXT_DATA__` strony wyników. Rzuca `ValueError`, gdy strona nie ma tego JSON-a. |
| `parse_listing_item(item, ds) -> dict \| None` | Zamienia ogłoszenie z JSON-a na słownik w formacie wiersza bronze (klucze w kolejności kolumn bronze; piętro i pokoje z enumów `FLOOR_MAPPING`/`ROOM_MAPPING`, brak piętra jako „Brak danych”, ulica surowa, `Data dodania` = `ds`). `None` dla ogłoszeń innych niż `FLAT` i bez dzielnicy lub miasta. |
| `parse_listing_items(items, ds) -> list[dict]` | Zamienia listę ogłoszeń na listę wierszy bronze: pomija `None` (inwestycje, brak dzielnicy/miasta) i duplikaty po ID. |
| `get_listing_id(item) -> str` | ID oferty z `slug` ogłoszenia (fragment po `-ID`); jedno miejsce z formatem ID dla parsera i scrapera. |
| `slim_listing_item(item) -> dict` | Zostawia w ogłoszeniu tylko pola z `LISTING_FIELDS` (te, których używa `parse_listing_item`), żeby XCom nie woził zdjęć, danych agencji itp. Brak któregoś pola daje `KeyError` od razu w `extract_data` (zamiast cichego `None`, które np. dla piętra zamieniłoby się w „Brak danych” dla wszystkich ofert). Test pilnuje, że odchudzenie nie zmienia wyniku parsowania. |

Od 22.10.2026 pipeline parsuje oferty z JSON-a `__NEXT_DATA__` (`get_listing_items` → `slim_listing_item` → `parse_listing_items`) zamiast z HTML-a; dawny parser HTML (`parse_offer(s)`, `get_apartment_id(s)`, `count_listing_items`) usunięto 26.10.2026 po czterech stabilnych nocach. Przed przełączeniem rekonsyliacja na próbce strony (17.10.2026, 54 mieszkania) pokazała zgodność wszystkich kolumn śledzonych przez snapshot poza jednym tytułem, którego parser HTML nie znalazł; jedna oferta tylko w HTML-u miała błędnie przypisane ID.


### `apartments/cleansing.py`

Bez Airflow i bez bazy: dostaje i zwraca DataFrame / pojedyncze wartości. Odczyt z bronze i zapis do stagingu zostają w tasku (wzorzec *functional core, imperative shell*).

| Funkcja | Opis |
|---|---|
| `clean_price(text) -> int \| None` | Cena w złotych, zaokrąglona. |
| `clean_area(text) -> float \| None` | Powierzchnia w m². |
| `clean_rooms(text) -> int \| None` | Liczba pokoi. |
| `clean_floor(text) -> int \| None` | Piętro: parter = 0, `Brak danych` = -1. |
| `clean_street(text) -> str \| None` | Ulica bez prefiksu `ul.`. |
| `clean_offers(df) -> DataFrame` | Filtruje wiersze (zakresy `-`, tylko miasta z `CITIES`), stosuje funkcje `clean_*` do kolumn (`Series.map`), usuwa `id` i `data_dodania`, resetuje indeks. |

Szczegółowe reguły: sekcja „Czyszczenie danych (staging)”. Uwaga: pomiar pokazał, że `map` z funkcjami Pythona jest przy ~3000 wierszy tak samo szybki jak wersja wektorowa pandas (ok. 3 ms), więc wybrano wersję łatwiejszą do testowania.

### `apartments/sql_loader.py` i `apartments/sql/`

Zapytania SQL leżą w osobnych plikach `.sql` (podświetlanie składni, można je uruchomić ręcznie w konsoli Neon). Parametry w stylu `%(data)s` zostają w plikach i są podstawiane przez `hook.run(..., parameters=...)`. Krótkie zapytania (`SELECT` w `create_staging_table`, `send_recommendations` i `send_price_drops`) zostały w kodzie tasków. SQL warstw silver i gold jest w projekcie dbt.

| Element | Opis |
|---|---|
| `SQL_DIR` | Katalog `apartments/sql/`, wyznaczony względem pliku modułu (`Path(__file__)`), a nie bieżącego katalogu procesu. Dzięki temu działa w workerze Airflow niezależnie od tego, gdzie proces wystartował. |
| `load_sql(name, directory=SQL_DIR) -> str` | Zwraca treść pliku `directory/name` (UTF-8). Rzuca `FileNotFoundError`, gdy pliku nie ma, i `ValueError` z nazwą pliku, gdy plik jest pusty lub zawiera same białe znaki (zamiast mało czytelnego `can't execute an empty query` z Postgresa). Parametr `directory` służy do testów (`tmp_path`). |


### `apartments/quality.py`

| Funkcja | Opis |
|---|---|
| `check_offer_volume(today, avg_7d, min_ratio=0.5) -> None` | Rzuca `ValueError`, gdy `today < min_ratio * avg_7d` (wynik dokładnie na progu przechodzi). Komunikat zawiera liczbę ofert, średnią i próg, bo trafia do alertu na Telegram. Przy `avg_7d is None` (brak historii) pomija check z ostrzeżeniem. Średnia przychodzi z SQL-a jako `float` (`::float`), bo `numeric` z Postgresa to w Pythonie `Decimal`, którego nie da się mnożyć przez `float`. |
| `find_failed_tests(run_results, manifest) -> list[dict]` | Łączy artefakty dbt po `unique_id` i zwraca testy o statusie `warn`/`fail`/`error` jako słowniki `description` (z `config.meta.alert`, zapasowo nazwa testu), `status`, `failures`, `relation_name`. Wpisy inne niż testy (np. modele po błędzie `dbt run`, `unique_id` bez prefiksu `test.`) pomija: ich awarię zgłasza alert taska, a przykładowe wiersze można pobrać tylko z tabel testów. Pusta lista, gdy wszystko przeszło. |
| `collect_failed_tests(target_dirs) -> list[dict]` | Dla każdego katalogu artefaktów dbt (`--target-path`) wczytuje `run_results.json` i `manifest.json` i woła `find_failed_tests`; łączy wyniki w kolejności katalogów (najpierw staging). Katalog bez `run_results.json` pomija z `WARNING` w logu, ze ścieżką, żeby brak plików (np. dbt padł przed zapisem, zła ścieżka) nie wyglądał jak „wszystkie testy przeszły”. |
| `format_quality_report(ds, problems, examples, max_examples=MAX_EXAMPLES) -> str` | Składa wiadomość: nagłówek z datą i liczbą problemów, dla każdego problemu opis, status i liczba wierszy oraz najwyżej `max_examples` linków do ofert (tylko wiersze z `bk`). Przycina do `MAX_TELEGRAM_LENGTH` (4096, limit Telegrama) i kończy znakiem `…`, jeśli ucięto. |
### `apartments/loading.py`

| Element | Opis |
|---|---|
| `BRONZE_KEYS` | Klucze słownika z `parse_listing_item` w kolejności kolumn w `sql/bronze_insert.sql`. Obie listy muszą się zgadzać. |
| `offers_to_bronze_rows(offers) -> list[tuple]` | Buduje krotki do `INSERT` po nazwach kluczy (`BRONZE_KEYS`), więc kolejność kluczy w słowniku nie ma znaczenia. Brak klucza → `KeyError` (zamiast cichego przesunięcia wartości do złych kolumn, które przyjęłyby tekstowe kolumny bronze). |
| `replace_bronze_day(conn, rows, ds) -> None` | W jednej transakcji psycopg2 (`with conn:`): `DELETE` dnia `ds` (`sql/bronze_delete_day.sql`), potem `executemany` z `sql/bronze_insert.sql`. Sukces = commit, wyjątek = rollback (bronze bez zmian) i wyjątek leci dalej do Airflow. Połączenie zamyka wywołujący (`load_data`, `finally`). |

Testy w `tests/test_loading.py` używają `tests/fake_db.FakeConnection`, które zapisuje wykonane operacje (`execute`, `executemany`, `commit`/`rollback`) zamiast łączyć się z bazą: sprawdzają kolejność (najpierw `DELETE`, potem `INSERT`), commit przy sukcesie i rollback bez commita przy awarii `INSERT`.

### `apartments/reports.py`

| Funkcja | Opis |
|---|---|
| `format_price_drops(ds, drops, city) -> str` | Treść wiadomości o obniżkach z dnia `ds` w mieście `city`: nagłówek, potem jedna linia na obniżkę (`dzielnica: stara -> nowa zł (procent) link`). `drops` to wiersze z `gold_price_changes` jako słowniki (`get_pandas_df(...).to_dict("records")`). Ceny z bazy przychodzą jako `float` (`double precision`), więc są zamieniane na `int` przed formatowaniem z separatorem tysięcy; procent pochodzi z kolumny modelu (jedno źródło prawdy). Pusta lista → „Brak obniżek z dnia ... dla miasta ...”. Bez importów z Airflow, pokryta testami w `tests/test_reports.py`. |
| `format_recommendations(ds, offers, city) -> str` | Treść wiadomości z polecanymi ofertami z dnia `ds` w mieście `city`: nagłówek, potem jedna linia na ofertę (`dzielnica -> link`) w kolejności wejścia (sortuje SQL). `offers` to słowniki (`to_dict("records")`), a nie krotki z `get_records`: dostęp po nazwie kolumny, więc nowa kolumna w `SELECT` niczego nie psuje. Pusta lista → „Brak polecanych ofert z dnia ... dla miasta ...”. Testy: 0/1/wiele ofert; test wielu ofert ma różne `bk` i dzielnice, żeby złapać błąd typu `offers[0]` zamiast `offer` (sprawdzone mutacją). `ds` i `city` to oba `str`, więc przy wywołaniu łatwo je zamienić bez błędu. |

### `apartments/notifications.py`

| Funkcja | Opis |
|---|---|
| `current_time_pl()` | Zwraca bieżącą godzinę w strefie `Europe/Warsaw` jako `HH:MM:SS` (kontenery Airflow działają w UTC). |
| `send_telegram(text, chat_ids_variable="telegram_id") -> None` | Wysyła wiadomość przez Telegram Bot API do odbiorców z Airflow Variable o nazwie `chat_ids_variable` (jedno lub kilka chat ID po przecinku; spacje wokół ID są ignorowane). Gdy tej zmiennej nie ma, wysyła na `telegram_id`. Rzuca wyjątek przy błędzie HTTP. Wysyłka idzie po kolei, więc błąd przy jednym odbiorcy przerywa wysyłkę do kolejnych (wcześniejsi już dostali wiadomość). |
| `notify_success(context)` | Callback sukcesu DAG-a (wywoływany tylko, gdy wszystkie taski przeszły, więc oznacza też zaliczony sanity check i testy dbt). Wysyła datę `ds`, godzinę oraz liczbę ofert w bronze z dnia runu i średnią z 7 dni (XCom `today` / `avg_7d` z `sanity_check_bronze`); przy braku historii zamiast średniej pisze „brak historii”. |
| `notify_task_failure(context)` | Callback porażki **taska** (`default_args`, działa dla każdego taska). Wysyła datę `ds`, godzinę, `task_id` i treść wyjątku z kontekstu (`context.get("exception")`), więc szczegóły pochodzą z komunikatu wyjątku danego taska. |

## Czyszczenie danych (staging)

Reguły są zaimplementowane w `dags/apartments/cleansing.py` (funkcje `clean_*`, pokryte testami w `tests/test_cleansing.py`). Brak wartości w bronze (`None`) daje `NULL` w stagingu.

| Kolumna | Format źródłowy | Reguła | Brak / nieznany format |
|---|---|---|---|
| `cena` | `1 339 038,30 zł` (separator tysięcy to twarda spacja `\xa0`) | zostają cyfry i separator dziesiętny, przecinek → kropka, zaokrąglenie do pełnych złotych (`round`, czyli zaokrąglanie bankierskie: `100,50` → 100), `int` | `NULL` (np. „Zapytaj o cenę”), z ostrzeżeniem w logu |
| `powierzchnia` | `128,63 m²` | przecinek → kropka, zostają cyfry i kropka, `float` | `NULL`, z ostrzeżeniem |
| `pokoje` | `6 pokoi` | same cyfry, `int` | `NULL`, z ostrzeżeniem |
| `piętro` | `parter`, `3 piętro`, `10+ piętro`, `Brak danych` | parter (bez względu na wielkość liter) → 0, `Brak danych` → -1, w pozostałych przypadkach same cyfry | -1; dla nieznanego formatu (np. „suterena”) dodatkowo ostrzeżenie w logu |
| `ulica` | `ul. Michała Ossowskiego` | usunięcie prefiksu `ul.` z początku i białych znaków z brzegów | `NULL` |

Filtry wierszy (stosowane do surowego tekstu, **przed** czyszczeniem wartości):
- odrzucane są oferty, w których `powierzchnia` lub `pokoje` zawierają `-` (inwestycje deweloperskie z zakresami, np. `40-65 m²`; po czyszczeniu dałyby `4065.0`),
- zostają tylko oferty z miast z `CITIES` (`config.py`; obecnie pięć miast),
- usuwane są kolumny `id` i `data_dodania`.

> Każda zmiana reguł czyszczenia zmienia wartości porównywane w SCD2, więc przy kolejnym runie wszystkie dotknięte oferty zostaną uznane za „zmienione”. Po takiej zmianie w fazie testów najprościej wyczyścić `apartments_silver` (`TRUNCATE`) i zbudować historię od nowa.

## Uruchomienie

1. Skopiuj plik konfiguracyjny i uzupełnij wartości:
   ```bash
   cp .env.example .env
   ```
   - `AIRFLOW_UID`: wynik komendy `id -u`
   - `AIRFLOW_FERNET_KEY`: klucz szyfrujący sekrety Airflow (instrukcja generowania w `.env.example`). **Zachowaj kopię klucza.** Bez niego Airflow nie odszyfruje zapisanych haseł.
   - `NEON_HOST`, `NEON_USER`, `NEON_PASSWORD`, `NEON_DB`: dane połączenia z bazą Neon (panel Neon → Connection details), używane przez dbt w kontenerze.
2. Uruchom Airflow:
   ```bash
   docker compose up -d
   ```
3. W UI Airflow (http://localhost:8080) skonfiguruj:
   - **Admin → Connections:** `my_postgres_conn` (typ Postgres, dane z panelu Neon, Extra: `{"sslmode": "require"}`)
   - **Admin → Variables:** `telegram_api_token` (token od @BotFather), `telegram_id` (chat ID na alerty i raport jakości), opcjonalnie `telegram_offers_chat_ids` (chat ID odbiorców ofert po przecinku, np. `111,222`; bez tej zmiennej oferty idą na `telegram_id`). Każdy odbiorca musi najpierw napisać do bota (np. `/start`), bo bot nie może zacząć rozmowy.
4. Włącz DAG `apartment_scrapper`.

Tabele i widoki tworzą się automatycznie przy pierwszym uruchomieniu.

**Konfiguracja jest przeznaczona wyłącznie do uruchomienia lokalnego.** `docker-compose.yaml` używa domyślnych haseł z oficjalnego pliku Airflow (`airflow`/`airflow` dla lokalnej bazy metadanych i konta administratora UI). Przed wystawieniem Airflow na serwer dostępny z sieci zmień je (zmienne `_AIRFLOW_WWW_USER_PASSWORD`, `POSTGRES_PASSWORD` i adresy połączeń w compose) i nie udostępniaj portu 8080 publicznie.

Przykładowe DAG-i Airflow są wyłączone (`AIRFLOW__CORE__LOAD_EXAMPLES: 'false'` w `docker-compose.yaml`), więc w UI widać tylko `apartment_scrapper` i `maintenance`. Zmiany zmiennych środowiskowych w compose wymagają `docker compose up -d`, żeby kontenery zostały odtworzone z nową konfiguracją.

## Dashboard (Streamlit)

Lokalny dashboard na widokach gold, w katalogu `dashboard/`. Działa tylko lokalnie: dane ofert nie są publikowane (patrz uwaga o scrapingu na początku).

| Plik | Opis |
|---|---|
| `app.py` | „Powłoka” Streamlit: połączenie z bazą (`st.connection`, wyniki zapytań w cache na godzinę) wybór miasta (`st.selectbox`) i trzy sekcje: nowe oferty per dzielnica (suwak liczby dni, wykres słupkowy), mediana czasu wiszenia oferty per dzielnica (wykres słupkowy z liczbą ofert w etykiecie; komunikat zamiast wykresu, gdy w mieście żadna dzielnica nie przekracza progu `time_on_market_min_offers`) oraz dzienna mediana ceny za m² (wybór dzielnic, wykres liniowy). |
| `data_prep.py` | Czyste funkcje na DataFrame, bez Streamlita (ten sam podział co DAG i `dags/apartments/`), pokryte testami w `tests/test_data_prep.py`. |
| `.streamlit/secrets.toml.example` | Wzór danych logowania; kopia `secrets.toml` jest ignorowana przez gita. |

**Wybór miasta:** jeden `st.selectbox` pod tytułem, a zaraz po nim filtr `df[df["miasto"] == miasto]` na wszystkich trzech DataFrame'ach (nadpisanie tych samych zmiennych, więc sekcje niżej, łącznie z listą dzielnic w multiselect, widzą tylko wybrane miasto). Funkcje w `data_prep.py` nie wiedzą o miastach: dostają dane już przefiltrowane. `selectbox`, a nie `multiselect`, bo nazwy dzielnic mogą się powtarzać między miastami i linie na wykresie mediany by się zlały. Opcje pochodzą z danych (`gold_new_offers_by_district`), a nie z `CITIES`: dashboard pokazuje to, co jest w bazie, nie zależy od kodu Airflowa, a nowe miasto pojawia się w tym widoku po pierwszym runie (w `gold_time_on_market` dopiero po zebraniu progu zamkniętych ofert).

`new_offers_last_days(df, days) -> DataFrame`: sumuje nowe oferty (`gold_new_offers_by_district`) per dzielnica z ostatnich `days` dni, licząc od najpóźniejszej `najst_data` w danych (a nie od dzisiejszej daty, żeby rano przed nocnym runem okno nie obejmowało dnia bez danych). Okno obejmuje dokładnie `days` dni (`days=7` przy ostatnim dniu 26.10 to 20-26.10). Daty konwertuje sama (baza zwraca `datetime.date`, w pandas kolumna `object`) na kopii, więc nie zmienia przekazanego DataFrame. Zwraca kolumny `dzielnica`, `liczba_ofert`, malejąco. Brak walidacji `days < 1`: jedynym wywołującym jest suwak z minimum 1 (walidacja na brzegu systemu); `days <= 0` daje pusty wynik.

`top_districts_by_offers(df, n) -> list[str]`: z widoku `gold_median_price_by_district` zwraca `n` dzielnic z największą liczbą ofert w ostatnim dniu danych (`max(dzien)`). Służy jako domyślny wybór (`default`) w `st.multiselect`, więc zwraca listę, a nie DataFrame. Każda dzielnica ma w jednym dniu jeden wiersz (test `unique_combination_of_columns(dzien, miasto, dzielnica)`; dashboard podaje dane już po filtrze miasta), dlatego wystarcza sortowanie bez `groupby`. Gdy dzielnic jest mniej niż `n`, zwraca wszystkie (bez błędu).

Wykres mediany: lista do wyboru (`options`) to wszystkie dzielnice z **całego** widoku, a nie tylko z ostatniego dnia. Dzielnica, która w danym dniu spadła poniżej progu `median_min_offers`, znika z widoku na ten dzień, ale jej historię nadal da się wybrać. Domyślnie zaznaczone są 3 dzielnice z `top_districts_by_offers`, liczone z danych, a nie wpisane na sztywno: `default` spoza `options` kończy się `StreamlitAPIException`. Pusty wybór pokazuje komunikat (`st.info`) zamiast pustego wykresu. Dane mają format długi (wiersz = dzień × dzielnica), więc `st.line_chart(..., color="dzielnica")` rysuje jedną linię na dzielnicę.

`duration_offer_label(df) -> DataFrame`: dokleja do wyniku `gold_time_on_market` kolumnę `etykieta` w formacie `Bogucice (n=70)`, gdzie `n` to liczba zamkniętych ofert, z których liczona jest mediana. Wykres używa jej jako osi X (`x="etykieta"`), więc przy każdym słupku widać wielkość próby: mediana z 11 ofert jest mniej pewna niż z 74. Pracuje na kopii (nie zmienia przekazanego DataFrame).

Wykres czasu wiszenia: słupki posortowane malejąco po medianie, pod nagłówkiem podpis o ograniczeniu modelu (liczone są tylko oferty, które już zniknęły, patrz `gold_time_on_market`). Strażnik pustego wyboru w sekcji mediany ceny to `if/else`, a nie `st.stop()`: `st.stop()` przerywa cały skrypt, więc ukryłby też sekcje poniżej.

**Uprawnienia:** dashboard łączy się rolą `dashboard_reader` tylko do odczytu (zasada najmniejszych uprawnień). Rolę tworzy się raz SQL-em (nie w zakładce *Roles* konsoli Neon, bo takie role dostają `neon_superuser`):

```sql
create role dashboard_reader with login password '<hasło>';
grant usage on schema public to dashboard_reader;
```

`SELECT` na widokach gold nadaje dbt (`+grants` w `dbt_project.yml`) przy każdym `dbt run`, bo odtworzony widok traci uprawnienia nadane ręcznie. Rola musi istnieć **przed** pierwszym `dbt run` z tą konfiguracją, inaczej `dbt run` padnie. Dostęp do innych tabel (np. `apartments_bronze`) kończy się `permission denied`.

**Uruchomienie:**

```bash
pip install -r requirements-dev.txt -r requirements-dashboard.txt
cp dashboard/.streamlit/secrets.toml.example dashboard/.streamlit/secrets.toml   # uzupełnij dane
cd dashboard && python -m streamlit run app.py                                  # http://localhost:8501
```

`python -m streamlit` zamiast samego `streamlit`, żeby uruchomić Streamlit z aktywnego venv (inna instalacja, np. z Anacondy, nie ma sterownika `psycopg2`). Streamlit szuka `.streamlit/secrets.toml` względem bieżącego katalogu, stąd `cd dashboard`.

## dbt

Warstwy silver i gold oraz testy danych są w projekcie dbt w katalogu `dbt/` (dbt Core z adapterem `dbt-postgres`, baza Neon). W Airflow dbt uruchamiają taski `dbt_deps`, `dbt_test_staging`, `dbt_snapshot`, `dbt_run` i `dbt_test`.

### Obraz Dockera (dbt w kontenerach Airflow)

Kontenery Airflow działają na własnym obrazie `apartments-airflow:dev` (`Dockerfile` w katalogu głównym), budowanym przez `docker compose up -d --build`:

- bazą jest `apache/airflow:2.10.1`,
- dbt jest zainstalowany w **osobnym** venv `/opt/dbt_venv` (z `requirements-dbt.txt`), bo jego zależności kolidują z Airflow; wywołanie: `/opt/dbt_venv/bin/dbt ...`,
- dodatkowo instalowany jest `git` (wymagany przez `dbt debug` / `dbt deps`).

W `docker-compose.yaml`:

| Ustawienie | Po co |
|---|---|
| `image: apartments-airflow:dev` + `build: .` | compose buduje obraz z `Dockerfile` i nadaje mu tę nazwę (nie nadpisuje oficjalnego `apache/airflow`) |
| volume `./dbt:/opt/airflow/dbt` | projekt dbt widoczny w kontenerach bez przebudowy obrazu |
| `DBT_PROFILES_DIR=/opt/airflow/dbt` | dbt czyta `dbt/profiles.yml` z repo (bez haseł, tylko `env_var`) |
| `NEON_HOST`, `NEON_USER`, `NEON_PASSWORD`, `NEON_DB` | dane połączenia z głównego `.env` (ignorowany przez gita, format `KLUCZ=wartość`); ustawione tylko w `airflow-worker`, bo przy `CeleryExecutor` taski wykonuje worker. Przy zmianie na `LocalExecutor` trzeba je przenieść do schedulera |

Sprawdzenie: `docker compose exec airflow-worker bash -c "cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt debug"`.

### Instalacja (lokalnie)

```bash
python3.12 -m venv .venv            # Python 3.12, jak w obrazie Airflow
source .venv/bin/activate
pip install -r requirements-dev.txt -r requirements-dbt.txt
```

dbt ma osobny plik zależności (`requirements-dbt.txt`), bo jego zależności kolidują z zależnościami Airflow (job `dag-import` w CI instaluje Airflow z plikiem constraints).

### Połączenie z bazą

Profil leży poza repo, w `~/.dbt/profiles.yml`, i nie zawiera haseł, tylko odwołania do zmiennych środowiskowych:

```yaml
apartments:
  target: dev
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('NEON_HOST') }}"
      user: "{{ env_var('NEON_USER') }}"
      password: "{{ env_var('NEON_PASSWORD') }}"
      dbname: "{{ env_var('NEON_DB') }}"
      port: 5432
      schema: public
      sslmode: require
      threads: 4
```

Wartości zmiennych trzymaj w `dbt/.env` (plik jest ignorowany przez gita) w postaci linii `export NEON_HOST=...` i ładuj komendą `source dbt/.env`. Sprawdzenie połączenia: `cd dbt && dbt debug`.

### Struktura

| Element | Opis |
|---|---|
| `models/sources.yml` | źródło `otodom.stg_apartments` (ładowane przez Airflow, dbt go nie tworzy) z testami zakresów |
| `snapshots/apartments_snapshot.yml` → `apartments_silver` | historia ofert (SCD2) |
| `models/gold/` | modele gold, materializowane jako widoki (`+materialized: view` w `dbt_project.yml`) |
| `gold_new_offers_by_district` | liczba ofert, które pojawiły się po raz pierwszy, per miasto, dzielnica i dzień (`ref('apartments_silver')`, daty jako `dbt_valid_from::date`) |
| `gold_recommended_offers` | nowe, niezmienione oferty spełniające kryteria wyszukiwania (źródło powiadomień) |
| `gold_price_changes` | zmiany cen ofert z historii SCD2 (funkcja okna `lag`) |
| `gold_median_price_by_district` | mediana ceny za m² per miasto, dzielnica i dzień (kalendarz + zapytanie „as of”); próg liczby ofert: zmienna `median_min_offers` |
| `gold_time_on_market` | mediana czasu wiszenia zamkniętych ofert per miasto i dzielnica; próg liczby ofert: zmienna `time_on_market_min_offers` |
| `gold_offers_with_break` | okresy wystawienia ofert (gaps and islands na SCD2); próg przerwy: zmienna `gap_max_days` |
| `gold_market_flow` | dzienne wejścia i zejścia ofert (na wyspach z `gold_offers_with_break`) oraz saldo per miasto, dzielnica i dzień |
| `macros/snapshot_get_time.sql` | nadpisuje czas snapshotu datą `run_date` przekazaną z Airflow (`ds`); bez niej używa aktualnego czasu |
| `migrations/` | jednorazowe skrypty zmian danych (uruchamiane ręcznie w transakcji, przy wstrzymanym DAG-u) |

Uruchomienie lokalne: `dbt build --vars 'run_date: <data>'` (snapshot → modele → testy w kolejności z grafu) albo pojedynczo `dbt snapshot`, `dbt run --select <model>`, `dbt test`.

Kryteria rekomendacji są zmiennymi dbt w `dbt_project.yml` (`vars`), a nie wartościami wpisanymi w SQL:

| Zmienna | Znaczenie |
|---|---|
| `recommended_min_price`, `recommended_max_price` | zakres ceny w zł |
| `recommended_min_area`, `recommended_max_area` | zakres powierzchni w m² |
| `recommended_districts` | słownik: miasto (nazwa jak w kolumnie `miasto`) → lista dzielnic; np. `Katowice: ['Dąb', ...]`, `Sosnowiec: ['Pogoń', ...]`. Nazwy kopiować z danych (`select distinct dzielnica ... where miasto = ...`): `in` porównuje całe napisy, więc np. `'Zagórze'` zamiast `'Zagórze Północ'` po cichu nie da żadnej rekomendacji |

Jednorazowa zmiana bez edycji pliku: `dbt run --select gold_recommended_offers --vars '{recommended_max_price: 500000}'`.

Liczba pokoi nie jest kryterium (od 15.11.2026): przy jednym budżecie dla wszystkich miast liczą się cena i powierzchnia, a warunek 3 pokoi odrzucał większość ofert (w silverze 159 z 742 pasujących cenowo i metrażowo). Przy 40-55 m² dominują teraz mieszkania 2-pokojowe.

### Snapshot `apartments_silver` (SCD2)

Historia ofert budowana przez dbt ze źródła `stg_apartments`. Mapowanie na ręczne SCD2 z `dags/apartments/sql/silver_*.sql`:

| Ręczne SCD2 | Snapshot dbt |
|---|---|
| klucz `bk` | `unique_key: bk` |
| porównanie kolumn (`IS NOT DISTINCT FROM`) | `strategy: check`, `check_cols`: cena, tytul, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro |
| `valid_from` / `valid_to` | `dbt_valid_from` / `dbt_valid_to` (`timestamp`) |
| `valid_to = '9999-12-31'` dla wersji aktualnej | `dbt_valid_to_current: "'9999-12-31'::timestamp"` |
| zamykanie ofert, które zniknęły ze stagingu | `hard_deletes: invalidate` |

Strategia `check`, a nie `timestamp`: Otodom nie podaje daty modyfikacji oferty, a data pobrania zmienia się codziennie dla każdej oferty, więc zmianę da się wykryć tylko przez porównanie wartości.

> Data wersji: makro `snapshot_get_time` używa zmiennej `run_date` (w DAG-u `{{ ds }}`), więc `dbt_valid_from` to data logiczna runu, a backfill zapisuje historię pod właściwym dniem. Ręczne `dbt snapshot` bez `run_date` używa aktualnego czasu.


### Migracje

Snapshot uruchomiony pierwszy raz 2026-10-08 nie miał historii sprzed tej daty (zimny start): wszystkie oferty wyglądałyby na „nowe” w dniu pierwszego uruchomienia. **001: historia do snapshotu.** Historię przeniesiono jednorazowo ze starego (ręcznego) silvera skryptem `dbt/migrations/001_silver_history_to_dbt_snapshot.sql`:

- mapowanie: `valid_from` → `dbt_valid_from` i `dbt_updated_at`, `valid_to` → `dbt_valid_to` (rzutowanie `date` → `timestamp`), `dbt_scd_id = md5(bk || '|' || dbt_updated_at)`, czyli tym samym wzorem co dbt,
- pominięto 5 wersji o zerowej długości (`valid_from = valid_to`), powstałych przy ponownych uruchomieniach DAG-a tego samego dnia. Przedział `[d, d)` nie obejmuje żadnego dnia, a takie wiersze dawałyby zduplikowane `dbt_scd_id`,
- skrypt działa w transakcji z checkami (liczba wierszy, liczba wersji aktualnych, unikalność `dbt_scd_id`); `COMMIT` wykonuje się ręcznie po sprawdzeniu wyników. Przed migracją wykonano kopię `apartments_silver_dbt_backup`,
- weryfikacja po migracji: `dbt test` i kolejny `dbt snapshot` przeszły bez błędów.
- skrypt jest powtarzalny (`TRUNCATE` + `INSERT`): 13.10.2026 uruchomiono go ponownie (przy wstrzymanym DAG-u, z kopią `apartments_silver_dbt_backup_20261013`), żeby usunąć wersje zapisane podczas testów z czasem uruchomienia zamiast `ds` i zacząć tryb równoległy od identycznego stanu.
- porównanie modelu `gold_new_offers_by_district_dbt` (na snapshocie) ze starym widokiem `gold_new_offers_by_district` (`EXCEPT` w obie strony) wykazało 5 różnic, każda o 1 ofertę, w dniach 2, 5 i 7 października. To błąd **starego** widoku: oferty z wersją o zerowej długości mają w `apartments_silver` dwa wiersze z tym samym `valid_from`, więc `JOIN` po `valid_from = najst_data` liczył je dwukrotnie (`count(*)`). Model dbt liczy je raz i jest poprawny. Raporty sprzed przełączenia na dbt mogą być w tych dniach zawyżone.

**002: wersje o zerowej długości** (`002_remove_zero_length_versions.sql`, 15.10.2026). Usunięto 5 wersji `dbt_valid_from = dbt_valid_to` powstałych przy trzech runach z tym samym `ds` 14.10. Kopie: `apartments_silver_dbt_backup_20261015`, `apartments_silver_backup_20261015` (ręczne SCD2).

**003: przełączenie** (`003_switch_to_dbt_silver.sql`, 15.10.2026, przy wstrzymanym DAG-u, w jednej transakcji): `apartments_silver` → `apartments_silver_legacy`, `apartments_silver_dbt` → `apartments_silver`, usunięcie starych widoków gold i modeli `*_dbt`. Migracji 001 **nie** uruchomiono ponownie, bo po rozjeździe z 14.10 to historia dbt była poprawniejsza od ręcznej. `apartments_silver_legacy` zostaje jako archiwum do czasu potwierdzenia stabilności.

### Paczki dbt

`dbt/packages.yml` deklaruje paczkę `dbt-labs/dbt_utils` (zakres `>=1.3.0, <2.0.0`), a `dbt/package-lock.yml` przypina zainstalowaną wersję (1.4.1). Paczki pobiera `dbt deps` do `dbt_packages/` (ignorowany przez gita). W DAG-u robi to task `dbt_deps` na początku ścieżki dbt, bo katalog `dbt/` jest montowany jako volume i paczki z obrazu byłyby przez niego przykryte. To paczki dbt (makra/testy SQL), a nie Pythona: nie trafiają do `requirements-*.txt`.

### Testy danych (dbt)

Uruchomienie: `dbt test` (w katalogu `dbt/`). Testy sprawdzają dane w bazie, a nie kod:

| Test | Rodzaj | Co sprawdza |
|---|---|---|
| `not_null` na `bk` w `apartments_silver` | generic (YAML w `snapshots/apartments_snapshot.yml`) | każda wersja oferty ma klucz |
| `unique` na `bk` z `where: dbt_valid_to = '9999-12-31'` | generic z filtrem | każda oferta ma najwyżej jedną aktualną wersję (odpowiednik `UNIQUE(bk, valid_to)` w ręcznym SCD2) |
| `tests/assert_bk_unique_current_versions.sql` | singular (własne zapytanie, zwraca błędne wiersze) | to samo co powyżej; przykład testu singular |
| `unique` na `stg_apartments.bk` | generic, na źródle | każda oferta występuje w stagingu raz. Snapshot wymaga unikalnego `unique_key`; duplikat (np. ta sama oferta w wynikach dwóch miast, gdyby ominęła deduplikację w `parse_listing_items`) mógłby dać dwie aktualne wersje w silverze. Błąd zatrzymuje snapshot |
| `dbt_utils.accepted_range` na `stg_apartments` (`cena`, `powierzchnia`, `pokoje`) | generic z paczki `dbt_utils`, na **źródle** | zakresy: cena 100 tys.–10 mln zł, powierzchnia 10–250 m², pokoje 1–10. `warn_if: ">0"` (nietypowe oferty, np. udziały, tylko ostrzegają), `error_if: ">30"` (dla ceny; od 22.11.2026, wcześniej 20) (masowe przekroczenie = prawdopodobny błąd parsowania, blokuje). `NULL` przechodzi test (brak wartości to osobny problem) |
| `dbt_utils.accepted_range` na `stg_apartments.piętro` | generic, na źródle | -1–10, `severity: error` bez progu: wartość spoza zakresu może wynikać tylko z błędu w `clean_floor` |
| `null_percent_below` na `stg_apartments` (`cena` < 5%, `powierzchnia` < 2%, `pokoje` < 2%) | własny generic (`tests/generic/null_percent_below.sql`), na źródle | odsetek `NULL` w kolumnie; pojedyncze braki są normalne (np. „zapytaj o cenę”, ok. 1,7% ofert), skok powyżej progu oznacza zmianę strony lub błąd parsera. Przekroczenie = `error`, który zatrzymuje snapshot |
| `dbt_utils.expression_is_true` `LENGTH(bk) = 5` na `stg_apartments` | generic z `dbt_utils`, na poziomie **tabeli** (na poziomie kolumny `dbt_utils` dokleja nazwę kolumny przed wyrażeniem, więc funkcja na kolumnie nie zadziała) | klucz oferty ma dokładnie 5 znaków (stan na 21.10.2026: wszystkie poprawne ID Otodom, np. `4DjOC`). Inna długość oznacza fantomowy klucz z parsera HTML (patrz „Znane ograniczenia”). `severity: warn`: kilka fantomów dziennie nie blokuje snapshotu, a trafiają do raportu jakości |

Testy na źródle `stg_apartments` uruchamia task `dbt_test_staging` (przed snapshotem, artefakty w `dbt/target_staging/`), pozostałe task `dbt_test` (artefakty w `dbt/target/`). Lokalnie: `dbt test --select source:otodom.stg_apartments` i `dbt test --exclude source:otodom.stg_apartments`.

## Testy

Testy jednostkowe modułów z `dags/apartments/` (bez Airflow i bez sieci) leżą w `tests/`.

```bash
pip install -r requirements-dev.txt
python3 -m pytest          # wszystkie testy
python3 -m pytest -v       # z nazwą każdego testu
```

Testy uruchamiają się automatycznie w **GitHub Actions** (`.github/workflows/tests.yml`) przy każdym pushu i pull requeście, na Pythonie 3.12 (ta sama wersja co w obrazie Airflow). Zależności instalowane są wyłącznie z `requirements-dev.txt`, więc każda biblioteka importowana przez moduły w `dags/apartments/` musi być tam wpisana.

Testy nie łączą się z internetem: `tests/test_scraping.py` podaje do `fetch_offers` fałszywą sesję (`FakeSession`, kolejne strony HTML z listy) i wyłącza `time.sleep` przez `monkeypatch`. Helper `fake_otodom` blokuje też `build_session`, więc test, który zapomni podać sesję, padnie zamiast łączyć się z Otodom.

`pytest.ini` dodaje `dags/` do `sys.path` (tak samo robi Airflow), dlatego w testach importujemy `from apartments.parsing import ...`.

## Znane cechy danych

Świadomie **nie** są filtrowane w stagingu (silver ma odzwierciedlać rynek; filtr dodaje się w konkretnym modelu gold, jak kryteria w `gold_recommended_offers`). Wychwytują je testy zakresów jako ostrzeżenia:

- **udziały w mieszkaniach** (np. 1/6 udziału za ok. 38 tys. zł): bardzo niskie ceny,
- **projekty inwestycyjne / całe budynki** z jedną dużą powierzchnią (np. 500 m²),
- **oferty bez ceny** („Zapytaj o cenę”): `cena` = `NULL`, kilkadziesiąt dziennie,
- **piętro 10 oznacza 10 lub wyżej**: Otodom pokazuje wyższe piętra jako „> 10”, więc dokładnego piętra nie da się odczytać.

Raporty liczące średnie (np. cena za m² per dzielnica) powinny te przypadki odfiltrować.

**Powiązane oferty pod różnymi `bk` (duplikaty biznesowe).** To samo mieszkanie bywa wystawione kilka razy, np. przez kilka biur przy umowie otwartej. `bk` jest unikalny, więc żaden test kluczy tego nie wykrywa. Analiza `dbt/analyses/price_changes_duplicates.sql` szuka par ofert, które zmieniły cenę **tego samego dnia z tej samej kwoty na tę samą** (self-join `gold_price_changes`, warunek `a.bk < b.bk` daje każdą parę raz). Porównanie po atrybutach (pokoje, metraż) nie działa: pierwsza znaleziona para (`4Bx91` / `4BxbR`) miała różne pokoje i powierzchnię, a tę samą cenę i prawie te same zdjęcia.

Wynik (03.11.2026): 9 zgodnych zmian cen w 8 parach (ok. 0,4% ofert), 1 para z różnymi dzielnicami (sąsiednie Śródmieście / Zawodzie). Ręczna weryfikacja 4 par w ogłoszeniach:
- 2 duplikaty (to samo mieszkanie, np. te same wizualizacje u dwóch sprzedawców),
- 1 nierozstrzygnięta (`4DuJn` / `4DuZB`: inni sprzedawcy i zdjęcia, reszta identyczna; umowa otwarta albo identyczne lokale),
- 1 nie-duplikat (`4AwHM` / `4x65X`: dwa mieszkania z jednej inwestycji na różnych piętrach, jedno z rynku pierwotnego, drugie z wtórnego, mimo dwóch wspólnych obniżek).

Metoda dobrze wykrywa oferty o **wspólnym źródle ceny** (ten sam właściciel, deweloper lub cennik), ale nie rozstrzyga, czy to **to samo mieszkanie** (ok. 2 z 4). Dlatego oferty **nie są deduplikowane**: automatyczne usuwanie wyrzucałoby prawdziwe, osobne oferty, a przy tej skali wpływ na mediany jest pomijalny. Słabszym dowodem są zgodne obniżki o okrągłe kwoty w popularnym segmencie (np. 349 000 → 339 000), bo zdarzają się przypadkiem; nietypowe kwoty (1 489 000 → 1 340 000) są mocniejsze. Obserwacja: pary wystawione jednocześnie mają bliskie `bk` (np. `4DuJn` / `4DuZB`), co sugeruje, że Otodom nadaje ID kolejno; to wskazówka do ręcznej oceny, nie reguła. Do ponownej oceny, gdy liczba par wyraźnie wzrośnie.

**Ceny psychologiczne (charm pricing).** Cyfra tysięcy ceny (`floor(cena / 1000)::int % 10`) w aktualnych ofertach (jedna wersja na ofertę, bez fantomów i ofert bez ceny; 2142 oferty, 04.11.2026) jest daleka od rozkładu równomiernego (~10% na cyfrę):

| cyfra | 9 | 0 | 5 | 4 | 8 | 7 | 6 | 3 | 2 | 1 |
|---|---|---|---|---|---|---|---|---|---|---|
| % ofert | 32,6 | 20,7 | 13,2 | 5,8 | 5,7 | 5,0 | 4,7 | 4,6 | 4,0 | 3,6 |

Co trzecia oferta kończy się na „…9 000” (399 000 zamiast 400 000), co piąta jest okrągła, a najrzadsza jest jedynka, czyli cena tuż nad progiem (401 000). Skutki dla analiz: ceny skupiają się tuż pod okrągłymi kwotami, więc progi typu „do 450 tys.” (`recommended_max_price`) obejmują dużo ofert z samej krawędzi; a zgodna obniżka na „…9 000” u dwóch ofert jest słabym dowodem duplikatu (patrz wyżej). Zapytanie: `dbt/analyses/charm_pricing.sql`. Liczone na aktualnych wersjach, bo wszystkie wersje SCD2 liczyłyby wielokrotnie oferty z wieloma obniżkami, które zwykle lądują na 9.

**Wersje SCD2, które nie są zmianą oferty.** Snapshot tworzy nową wersję, gdy zmieni się którakolwiek z 8 kolumn `check_cols`. Analiza `dbt/analyses/snapshot_version_artifacts.sql` porównuje każdą wersję z poprzednią (`lag` po kolumnach, `is distinct from`, żeby zmiana `NULL` → wartość też się liczyła) i wyróżnia **artefakty**: wersje, które stykają się z poprzednią (`dbt_valid_from` = poprzedni `dbt_valid_to`), a żadna kolumna się nie zmieniła. Stan na 04.11.2026: 428 artefaktów w 8 dniach, wszystkie do 22.10:

| okres | dni | artefakty | przyczyna |
|---|---|---|---|
| ręczne SCD2 (do 14.10) | 05, 07, 12, 13, 14.10 | 349 | powtórzone runy tego samego dnia; migracja 001 usunęła wersje 0-dniowe, zostawiając „szwy” w miejscu, gdzie oferta była zamknięta i otwarta ponownie |
| przejście na dbt | 15.10 | 51 | dzień migracji |
| snapshot dbt | 16.10, 22.10 | 28 | powtórzone runy przy zmianach w pipeline (22.10: wdrożenie parsera JSON) |

Przykład: `4u8YP` ma wersję `[13.10, 14.10)`, identyczną we wszystkich kolumnach z poprzednią `[09.10, 13.10)`. Mechanizm: run doszedł do snapshotu z niepełnymi danymi i zamknął ofertę z datą `ds`, a ponowny run z tym samym `ds` otworzył ją na nowo (`dbt_valid_from` to `ds`, a nie czas zegarowy). Ponowne uruchomienie jest więc bezpieczne, gdy pierwsza próba **nie doszła** do `dbt_snapshot` (np. 02.11.2026: `extract_data` padł na braku internetu, *Clear* nie dał żadnego artefaktu). Artefakty nie psują zapytań „stan na dzień”, wysp ani `gold_price_changes` (test `cena <> poprzednia_cena`), ale zawyżają każdą statystykę liczby zmian. Ten sam mechanizm daje **wersje 0-dniowe** (`dbt_valid_from = dbt_valid_to`): 11, w tym 1 fantom, powstałe po migracji 002, która usunęła wcześniejsze: 3 z 15.10 (dzień migracji), 2 z 16.10 i 6 z 22.10.2026 (wdrożenie parsera JSON), czyli w tych samych dniach co artefakty. Nowe wersje 0-dniowe wychwytuje test `dbt_valid_from < dbt_valid_to` w `apartments_snapshot.yml` (`severity: warn`, z filtrem `dbt_valid_from > '2026-10-22'`, żeby nie zgłaszał znanych przypadków).

**Zmiana parsera 22.10.2026 jako zmiana danych.** Tego dnia 184 wersje zmieniły kolumny (zwykle 10-70 dziennie), głównie `ulica`: 86 zmian wobec 2 dzień później. Parser HTML nie podawał ulicy dla części ofert (`NULL`), a JSON `__NEXT_DATA__` podaje (np. `NULL` → `Gdańska`); część ulic zmieniła też zapis (`Marii Skłodowskiej-Curie` → `M. Curie-Skłodowskiej`). Snapshot uznał to za zmiany ofert, więc 22.10 ma sztucznie dużo nowych wersji. Kolumna `ulica` to tekst wpisywany przez sprzedawców (np. `al.Korfantego`, `Aleja Wojciecha Korfantego`, `skwer Skwer Roberta Oszka`, `Osiedle Ligota Park!!!`), więc bez normalizacji nie nadaje się do grupowania ani łączenia.

**Rynek pierwotny jest już w danych.** Wyniki wyszukiwania Otodom obejmują część ofert deweloperskich (np. `4AwHM`), więc dane nie są wyłącznie rynkiem wtórnym, choć scraper nie pobiera osobno ofert z rynku pierwotnego.

**Szablonowe tytuły to nie rynek pierwotny.** Część ofert ma tytuły z jednego generatora: `2-pokojowe mieszkanie 46m2 + balkon Bezpośrednio`, z rotującymi dopiskami (`Bezpośrednio` / `Bez Prowizji` / `Bez Pośredników`) i wariantami `apartament inwestycyjny` / `lokal`. Szablony znaleziono, zamieniając cyfry w tytule na `#` (`regexp_replace`) i grupując po takim „szkielecie”; dokładny szkielet rozbijał jedną rodzinę na kilkanaście grup, więc do liczenia służy wzorzec `^\d+-pokojow[ey] (mieszkanie|apartament inwestycyjny|lokal) \d+m2`. Wzorzec luźniejszy (`^\d+-pokoj`) łapał też ręcznie pisane tytuły (`3-pokojowe mieszkanie po remoncie`), a ściślejszy gubił warianty z tego samego generatora. Analiza `dbt/analyses/templated_listing.sql` zestawia szablon z drugim sygnałem: ceną, która nie kończy się na 000 (`cena % 1000 <> 0`). Stan na 06.11.2026 (2177 aktualnych ofert):

| grupa | oferty | cena nieokrągła | brak ceny |
|---|---|---|---|
| z szablonem | 338 (15,5%) | 82,8% | 7,4% |
| bez szablonu | 1839 | 31,1% | 0,05% |

Sygnały są silnie powiązane, ale hipoteza „to oferty deweloperskie” **nie potwierdziła się**: w losowej próbce ofert z szablonem i nieokrągłą ceną 0 z 5 miało „pierwotny” w polu *Rynek* na Otodom. Prawdopodobnie to jeden duży sprzedawca z systemem do ogłoszeń (np. firma kupująca i odsprzedająca mieszkania), ale tego nie zweryfikowano (próbka 5 ofert, bez danych o sprzedawcy). Ewentualny wpływ: jeden sprzedawca z ~15% ofert może przesuwać mediany cen w dzielnicach (`gold_median_price_by_district`).

## Znane ograniczenia i plany

- **Pierwszy dzień nowego miasta** (Sosnowiec: 13.11.2026; Chorzów, Ruda Śląska i Siemianowice Śląskie: 21.11.2026) to pełny load: wszystkie wiszące oferty trafiają do bazy jednego dnia, więc `gold_new_offers_by_district` pokazuje wtedy skok „nowych ofert”, który nie jest nową podażą (dane *cenzurowane lewostronnie*, jak 02.10.2026 dla Katowic). `gold_time_on_market` i `gold_market_flow` pomijają ten dzień per miasto; `gold_new_offers_by_district` i `gold_offers_with_break` go nie filtrują, więc ten dzień trzeba pominąć przy interpretacji. Również `gold_recommended_offers` go nie wycina: jeśli dzielnice nowego miasta trafią do `recommended_districts` **przed** jego pierwszym runem, pierwsze powiadomienie dla tego miasta będzie zrzutem pasujących ofert z całego rynku (do `LIMIT`), a nie nowościami. Bezpieczna kolejność: najpierw miasto w `CITIES`, dzielnice po pierwszym runie (jak przy Sosnowcu).
- **Mysłowice bez dzielnic:** Otodom nie podaje dla ofert z Mysłowic poziomu `district` w `location.reverseGeocoding.locations`, a `parse_listing_item` pomija oferty bez dzielnicy (`logger.warning`). Pierwszy run (21.11.2026) pobrał więc 5 stron Mysłowic i nie zapisał żadnej oferty; pipeline przeszedł na zielono, a brak wyszedł dopiero przy porównaniu liczby ofert per miasto (sanity check jest globalny, więc małe miasto z zerem go nie rusza). Miasto usunięte z `CITIES` (22.11.2026). Odrzucona alternatywa: `dzielnica = miasto` przy braku dzielnicy, bo zmieniłaby zachowanie dla wszystkich miast (oferty bez dzielnicy z Katowic, dziś pomijane, weszłyby jako dzielnica „Katowice”) i mieszała medianę miasta z medianami dzielnic.
- **Próg testu `accepted_range` na `cena` jest absolutny** (`error_if: ">30"`, podniesiony z 20 przy dodaniu kolejnych miast, 22.11.2026): liczba ofert spoza zakresu rośnie z liczbą ofert, więc przy kolejnych miastach może wymagać ponownego podbicia. Lepszy byłby próg procentowy, jak w `null_percent_below`.
- Do 18.10.2026 scraper kończył na pierwszej stronie bez nowych ID (ok. 35-43 strona). Pierwszy pełny run (20.10.2026) pokazał, że to zatrzymanie gubiło niewiele: z 80 stron wyników pobrano 2184 unikalne oferty (wcześniej ok. 2000-2300), a strony 41-80 zawierały razem ok. 600 artykułów, od ok. 65. strony po 1-3. Historia SCD2 sprzed tej daty ma przez to fałszywe „zniknięcia” ofert z końcowych stron, a analiza przerw (29.10.2026) pokazała, że nie są one pojedyncze. **Incydent 06-09.10.2026:** runy 06, 08 i 09.10 zebrały po ok. 1630-1660 ofert zamiast ok. 2000 (bronze), więc snapshot zamknął 06.10 ok. 211 ofert, które wróciły dopiero 10.10 (przerwa 4 dni). Run 07.10 miał normalną liczbę ofert (2033), ale tylko 8 z tych 211: przesuwające się wyniki i wczesne zatrzymanie sprawiały, że nawet „pełny” run zbierał inny zestaw ofert. Liczba wierszy nie jest więc miarą kompletności. Logi Airflow z tego okresu są już usunięte (retencja), przyczynę ustalono z bronze. Skala w całej historii (do 29.10.2026): 2549 przerw w 1088 ofertach, ponad połowa (1058) trwa 1 dzień (oferta zgubiona w jednym runie), a nietypowy „garb” przy 4 dniach (300 przerw wobec 180 przy 3 dniach) to właśnie ten incydent. Modele liczące czas na historii muszą traktować krótkie przerwy jako ciągłość (np. `gold_time_on_market` liczy `max - min`, a `gold_offers_with_break` skleja przerwy do `gap_max_days` = 4 dni w jedną wyspę).
- Otodom zwraca czasem w środku wyników strony z kilkoma ofertami zamiast ok. 60 (potwierdzone w przeglądarce 19.10.2026; HTML i `__NEXT_DATA__` mają wtedy tyle samo ogłoszeń). To one zatrzymywały dawną heurystykę „brak nowych ID” i chwilową wersję z ponawianiem „chudych” stron (18-19.10). Scraper przyjmuje je normalnie; kompletność ocenia log z `totalItems`, a twardą ochroną przed niepełnym snapshotem jest sanity check liczby ofert.
- Do 22.10.2026 przez XCom przechodziła lista HTML ofert (ok. 18 kB na `<article>`, ok. 48 MB na run). Od przełączenia na JSON przechodzą odchudzone ogłoszenia (kilka pól na ogłoszenie).
- **Fantomowe klucze ofert (dawny parser HTML, do 22.10.2026).** Parser HTML (`get_apartment_id`) brał ID z pierwszego linku w karcie oferty, a w części kart ten link prowadzi gdzie indziej: do inwestycji deweloperskiej (ID liczbowe, 7-8 znaków, np. `11570394`) albo do ogłoszenia „polecanego” (`/hpr/...`, 6 znaków, np. `9P5lkd`). Taki wiersz ma dane innej oferty pod cudzym kluczem: pod jednym ID inwestycji pojawiają się z dnia na dzień różne lokale, co w silver wygląda na częste zmiany ceny (np. `11570394`: 10 wersji, cztery różne mieszkania), a fantom `/hpr/` duplikuje istniejącą ofertę. Skala: 19 z ok. 3400 kluczy w bronze (stan na 21.10.2026; wszystkie poprawne klucze mają 5 znaków). Wiersze zostają w historii (silver to zapis tego, co zebrano); nowe wykrywa test `LENGTH(bk) = 5` na stagingu, przyczynę usunie przejście na JSON `__NEXT_DATA__` (każde ogłoszenie ma tam własny `slug`), a raporty z historii cen muszą te klucze pomijać. Od przełączenia na JSON (22.10.2026) nowe fantomy nie powinny powstawać; test powinien zgłaszać 0 wierszy.
- `totalItems` z paginacji Otodom (ok. 5700) liczy szerzej niż mieszkania pobierane przez scraper (ok. 2200; prawdopodobnie razem z inwestycjami i ich lokalami), więc procent w logu kompletności nie oznacza odsetka brakujących ofert. Obserwowana jest jego stabilność między runami (20.10.2026: 37,97%).
- Do `apartments_bronze` trafiają też dane z runów zatrzymanych później przez sanity check (np. 150 ofert z 17.10.2026). Zaniżają one średnią z 7 dni używaną przez sanity check (20.10.2026: średnia 1659 przy ok. 2200 ofert dziennie).
- Kilka runów z tym samym `ds`: jeśli oferta zmieni się między nimi, snapshot tworzy wersję o zerowej długości (`dbt_valid_from = dbt_valid_to`), niewidoczną w zapytaniach o stan na dany dzień. Taka wersja ma ten sam `dbt_scd_id` co następna, więc przy kolejnej zmianie oferty dbt zaktualizuje `dbt_valid_to` w obu wierszach. Unikać wielokrotnych runów tego samego dnia; ewentualne wersje zerowe można usunąć jak w migracji 002.
- `apartments_silver_legacy` i kopie `*_backup_*` do usunięcia po okresie stabilnego działania dbt.
- `clean_street` usuwa tylko prefiks `ul.`; aleje (`al.`), place (`pl.`) i osiedla (`os.`) zachowują prefiks, więc ta sama ulica może pojawić się w dwóch wariantach, jeśli Otodom zapisze ją niespójnie.
- Tekst `"Brak danych"` jest zapisywany w `parse_listing_item` i rozpoznawany w `clean_floor` (ten sam literał w dwóch modułach). Planowane: wspólna stała.
- Oferty inwestycji deweloperskich (zakresy typu „40-65 m²”, „2-4 pokoje”) są odrzucane w stagingu — wymagają innego sposobu scrapowania. Planowane: pobieranie ich z osobnego źródła (rynek pierwotny) jako ćwiczenie integracji danych z wielu źródeł.
- Kolejne raporty gold: najdłużej wiszące oferty; zmiany cen są w `gold_price_changes` (raport/wykres na nich do zrobienia).

## Roadmapa

Projekt działa lokalnie (Docker Compose); kolejny projekt, od zera w chmurze (Azure), będzie osobnym repozytorium.

**Etap 1: jakość i CI**
- [ ] Adnotacje typów w `notifications.py` i `parsing.py`, potem `disallow_untyped_defs` w `mypy.ini`.
- [ ] mypy dla pliku DAG-a (w jobie CI `dag-import`, który ma zainstalowany Airflow).
- [ ] dbt w CI: `dbt parse` (bez prawdziwej bazy), ewentualnie sqlfluff.
- [ ] Raport jakości: ostrzeżenie, gdy artefakt dbt jest nieświeży (`metadata.generated_at` w `run_results.json`).
- [ ] Raport jakości: bez powtarzających się linków; `get_pandas_df` przez silnik SQLAlchemy (usuwa `UserWarning` pandas).
- [ ] Build obrazu Dockera w CI.

**Etap 2: dług techniczny** (szczegóły w „Znane ograniczenia i plany”)
- [ ] `load_data`: wstawianie po nazwach kluczy zamiast kolejności.
- [ ] Wspólna stała dla `"Brak danych"`.
- [ ] `clean_street`: prefiksy `al.`, `pl.`, `os.`.
- [x] Paginacja z JSON-a `__NEXT_DATA__` (`totalPages`) zamiast heurystyki „brak nowych ID”.
- [ ] Lepsza miara kompletności scrapingu (np. liczba ogłoszeń `FLAT` w `__NEXT_DATA__` vs pobrane oferty) i próg po zebraniu danych z kilku nocy.
- [x] Parsowanie ofert z JSON-a `__NEXT_DATA__` zamiast HTML-a (22.10.2026).
- [x] Usunięcie parsera HTML po czterech stabilnych nocach (26.10.2026).
- [ ] Przy upgradzie do Airflow 3: `schedule_interval` → `schedule`.
- [ ] Usunięcie `apartments_silver_legacy` i kopii `*_backup_*` (po ok. miesiącu stabilnego dbt, połowa listopada 2026).

**Etap 3: widoczny efekt**
- [x] Model gold: zmiany cen ofert na historii SCD2 (`gold_price_changes`, 23.10.2026).
- [x] Model gold: mediana ceny za m² per dzielnica i dzień (`gold_median_price_by_district`, 27.10.2026).
- [x] Model gold: mediana czasu wiszenia oferty per dzielnica (`gold_time_on_market`, 28.10.2026).
- [x] Model gold: okresy wystawienia ofert, gaps and islands (`gold_offers_with_break`, 02.11.2026).
- [x] Model gold: dzienny przepływ ofert, wejścia/zejścia i saldo (`gold_market_flow`, 21.11.2026).
- [ ] `gold_market_flow`: pomijanie zniknięć z ostatnich `gap_max_days` dni i kalendarz dni bez zdarzeń.
- [ ] dbt: osobny target/schemat deweloperski (`dev`), żeby testować modele bez przebudowy widoków produkcyjnych.
- [ ] Dead man's switch: zewnętrzny monitor (np. healthchecks.io) alarmujący, gdy nocny run w ogóle się nie odbył.
- [ ] `gold_time_on_market`: oferta zamknięta dopiero po nieobecności dłuższej niż `gap_max_days` (dziś oferta zgubiona w ostatnim runie liczy się jako zamknięta).
- [x] Dashboard Streamlit na warstwie gold: nowe oferty per dzielnica (27.10.2026).
- [x] Dashboard: wykres mediany ceny za m² w czasie (28.10.2026).
- [x] Dashboard: zrzut ekranu w README (29.11.2026).

**Etap 4: rozszerzenia (opcjonalne)**
- [ ] Rynek pierwotny jako drugie źródło danych (część ofert deweloperskich już trafia z wyników wyszukiwania, patrz „Znane cechy danych”).
- [x] Kolejne miasta: Sosnowiec (13.11.2026), Chorzów, Ruda Śląska, Siemianowice Śląskie (21.11.2026); Mysłowice dodane i wycofane (22.11.2026, brak dzielnic, patrz „Znane ograniczenia”).
- [x] Duplikaty biznesowe: eksploracja (`dbt/analyses/price_changes_duplicates.sql`, 03.11.2026); decyzja: bez deduplikacji, opis w „Znane cechy danych”.
- [ ] Wykrywanie „okazji”: oferty tańsze niż wynika z dzielnicy, metrażu i piętra.

**Kryteria ukończenia (Definition of Done)**
- [ ] 3-4 tygodnie nocnych runów bez ręcznej interwencji.
- [x] Świeży `git clone` + README → działający pipeline w mniej niż 30 minut (sprawdzone na innym komputerze, listopad 2026).
- [x] Efekt widoczny w README (zrzut dashboardu).
