# Apartments Data Warehouse

[🇵🇱 Polski](README.md) · 🇬🇧 English

[![Tests](https://github.com/adamm553/apartments_data_warehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/adamm553/apartments_data_warehouse/actions/workflows/tests.yml)

An ETL pipeline that every day collects apartment-for-sale listings in five cities of the Silesia region in Poland (Katowice, Sosnowiec, Chorzów, Ruda Śląska, Siemianowice Śląskie) from the Otodom portal, cleans them and stores them with a full change history. Built with Apache Airflow (extraction, parsing and cleansing in Python) and dbt (SCD2 history and the gold layer) in a medallion architecture (bronze → silver → gold).

> **A note on scraping.** This is an educational project. The scraper fetches search results once a day, with a 5-second pause between pages and a limited number of retries on errors, so as not to put load on the site. The collected data is used only for learning and is not published or shared. Check Otodom's terms of service before running it; you use the code at your own risk.

> **A note on language.** The code, table and column names, log messages and Telegram notifications are in Polish (the project targets a Polish market). The most common terms are translated in the [glossary](#glossary-of-polish-names).

![Streamlit dashboard: new listings, time on market and median price per m² by district](docs/dashboard.png)

## At a glance

- **What it does:** every night Airflow fetches a few thousand listings from five cities, loads them into Postgres (Neon), dbt builds a change history (SCD type 2) and 7 analytical models, and after the run recommended listings and price drops per city are sent to Telegram.
- **Scale:** about 2 months of history (since 2026-10-02), several thousand listings with a full version history, one DAG running every night without manual intervention.
- **Tests:** `pytest` for the Python logic (scraping, parsing, cleansing, reports) in GitHub Actions, plus dbt data tests as a gate before anything is written to history.

### Most interesting problems and how I solved them

| Problem | Solution |
|---|---|
| Hand-written SCD2 SQL had to be replaced with dbt without risking the history. | Both paths ran in parallel for several days with a reconciliation test. The difference exposed a bug in the old version (`UniqueViolation` on multiple runs of the same day), so the switch was made based on data, not faith ([Migrations](#migrations)). |
| Incomplete scraper runs (2026-10-06 to 10-09) "closed" about 211 listings in history, which came back 4 days later. | A quality gate **before** the snapshot: a listing volume sanity check and staging tests (`dbt_test_staging`) stop the pipeline. In analyses, listing periods are stitched together with the *gaps and islands* technique, with the gap threshold taken from the data distribution ([`gold_offers_with_break`](#gold_offers_with_break-view-dbt-model)). |
| The HTML parser took the listing ID from the first link in the card, which sometimes pointed to a different listing (phantom keys). | A key length test on staging detected the problem, and the scraper moved from HTML to the `__NEXT_DATA__` JSON with an unambiguous ID ([Known limitations](#known-limitations-and-plans)). |
| A naive median time on market is biased low: some listings are still active, and the first day of data is the whole market, not new listings. | Left and right censoring named explicitly and handled in the models (first day computed per city); limitations that can't be removed are documented next to the model ([`gold_time_on_market`](#gold_time_on_market-view-dbt-model)). |
| Re-running the same day added duplicates to the bronze layer. | Idempotent load: delete-insert of the day in a single transaction ([DAG tasks](#tasks-of-the-apartment_scrapper-dag)). |
| Adding cities: the pipeline went green while one city had 0 listings (Otodom doesn't provide districts there). | Caught by comparing counts per city; the city was removed with a documented decision. Lesson: a global sanity check can't see a failure of a small part of the data ([Known limitations](#known-limitations-and-plans)). |

### Contents

[Architecture](#architecture) · [Stack](#stack) · [Data model](#data-model) · [DAG tasks](#tasks-of-the-apartment_scrapper-dag) · [Code structure](#code-structure) · [Data cleansing](#data-cleansing-staging) · [Getting started](#getting-started) · [Dashboard](#dashboard-streamlit) · [dbt](#dbt) · [Tests](#tests) · [Known data characteristics](#known-data-characteristics) · [Known limitations](#known-limitations-and-plans) · [Roadmap](#roadmap)

## Architecture

```
Otodom (__NEXT_DATA__ JSON in the search results HTML)
   │  extract_data        scraping of consecutive results pages
   ▼
transform_data            listing parsing, deduplication
   │
   ▼
apartments_bronze         raw data, daily snapshot                  [load_data]
   │                      listing volume sanity check               [sanity_check_bronze]
   ▼
stg_apartments            cleaned snapshot of the current day       [create_staging_table]
   │                      staging tests (ranges, % NULL) = gate     [dbt_test_staging]
   ▼  ───────────────────────────── dbt ─────────────────────────────
apartments_silver         listing history (SCD2, dbt snapshot)      [dbt_snapshot]
   │
   ├──▶ gold_new_offers_by_district   new listings per city, district and day [dbt_run]
   ├──▶ gold_recommended_offers       new listings matching the criteria   [dbt_run]
   ├──▶ gold_price_changes            listing price changes                [dbt_run]
   ├──▶ gold_median_price_by_district median price per m² per city/district/day [dbt_run]
   ├──▶ gold_time_on_market           median time on market per district   [dbt_run]
   └──▶ gold_offers_with_break        listing periods ("islands")          [dbt_run]
          └──▶ gold_market_flow       daily listing inflows/outflows and net [dbt_run]
   │
   ▼
dbt data tests                                                        [dbt_test]
   ├──▶ data quality report to Telegram                               [report_data_quality]
   ├──▶ recommended listings to Telegram                              [send_recommendations]
   └──▶ today's price drops to Telegram                               [send_price_drops]
```

Python in Airflow fetches, parses, cleans and loads data into bronze and staging. Everything from staging upward (history and gold) is built by dbt. `send_recommendations` only reads the finished `gold_recommended_offers` model.

**dbt migration history:** until 2026-10-15 silver and gold were built with hand-written SQL (`process_silver_layer`, `process_gold_layer`). From 10-13 both paths ran in parallel with a reconciliation test; a mismatch revealed that the hand-written SCD2 lost changes on multiple runs with the same `ds` (a `UniqueViolation` error), while dbt recorded them correctly, so on 10-15 the pipeline was switched to dbt (details: "dbt → Migrations").

Between `load_data` and staging, `sanity_check_bronze` stops the pipeline when the number of listings is suspiciously low.

Four kinds of messages are sent to Telegram. Recommended listings and price drops (including "none" messages) go to the recipients in the `telegram_offers_chat_ids` Variable, while the quality report and DAG status go only to `telegram_id`:
- **recommended listings**: a separate message for each city in `CITIES`, up to 10 new listings of the day matching the criteria (district + link),
- **price drops**: a separate message for each city in `CITIES`, up to 10 largest percentage drops of the day (district, old → new price, percent, link), from the `gold_price_changes` model; when there are none, a "no price drops" message,
- **data quality report**: dbt tests with warnings or errors, with links to sample listings (task `report_data_quality`, only when something failed),
- **DAG status**: success with the listing count and the 7-day average (DAG callback), or the failure of a specific task with its name and exception message (task callback in `default_args`, sent after the last failed attempt).

## Stack

| Component | Technology |
|---|---|
| Orchestration | Apache Airflow 2.10 (Docker Compose, CeleryExecutor) |
| Database | Cloud PostgreSQL ([Neon](https://neon.com)) |
| Scraping | `requests`, `BeautifulSoup` |
| Transformations | `pandas` (staging), dbt Core + `dbt_utils` (silver, gold, data tests) |
| Notifications | Telegram Bot API |
| Dashboard | Streamlit (local, read-only database role) |

## Data model

### Glossary of Polish names

| Polish | English |
|---|---|
| `bk` | business key: Otodom listing ID |
| `miasto`, `dzielnica`, `ulica` | city, district, street |
| `cena`, `powierzchnia`, `pokoje`, `piętro`, `tytul` | price, area, rooms, floor, title |
| `data_dodania`, `dzien`, `najst_data` | date added (run date), day, earliest date |
| `liczba_ofert`, `mediana_ceny_m2`, `mediana_wiszenia_ofert` | number of listings, median price per m², median time on market |
| `nowe`, `znikniete`, `saldo` | new, disappeared, net |
| `wyspa`, `numer_wyspy`, `poczatek_wyspy`, `koniec_wyspy`, `przerwa`, `czy_aktywna` | island, island number, island start, island end, gap, is active |
| `poprzednia_cena`, `roznica_cen`, `data_zmiany` | previous price, price difference, change date |
| „Brak danych”, „Zapytaj o cenę” | "No data", "Ask for price" |

### `apartments_bronze`
Daily snapshot of listings in raw form (all columns as text).
- Unique key: `(bk, data_dodania)`. Re-running the same day replaces that day's rows (delete-insert in a transaction, task `load_data`) instead of creating duplicates.

### `stg_apartments`
Working table: a cleaned snapshot of **the current run only** (numeric types, filtered to the cities in `CITIES`). Overwritten on every run.

### `apartments_silver` (SCD type 2, dbt snapshot)
Listing history built by `dbt snapshot`. Every change in a listing's data creates a new row version.

| Column | Meaning |
|---|---|
| `bk` | Otodom listing ID (business key) |
| data columns | `tytul`, `cena`, `pokoje`, `powierzchnia`, `ulica`, `dzielnica`, `miasto`, `piętro` (as in `stg_apartments`) |
| `dbt_valid_from` | start of the version's validity: the run's logical date (`ds`) as a `timestamp` |
| `dbt_valid_to` | end of validity (exclusive). `9999-12-31` marks the current version |
| `dbt_scd_id`, `dbt_updated_at` | dbt technical columns (version ID, moment it was recorded) |

Validity intervals are half-open: `[dbt_valid_from, dbt_valid_to)`. Listings that disappeared from staging are closed (`hard_deletes: invalidate`). Uniqueness of the current version is enforced by dbt tests.

Current state of the market: `SELECT * FROM apartments_silver WHERE dbt_valid_to = '9999-12-31';`

The previous, hand-built history is kept as the `apartments_silver_legacy` table (`valid_from`/`valid_to` columns, `date` type), not updated since 2026-10-15.

### `gold_new_offers_by_district` (view, dbt model)
Number of listings that appeared for the first time, by city, district and day. One row = one triple (`miasto`, `dzielnica`, `najst_data`), checked with the `unique_combination_of_columns` test.

### `gold_recommended_offers` (view, dbt model)
New listings whose current version is still their first version (unchanged since they appeared) and that match the search criteria. The criteria are dbt variables (`vars` in `dbt_project.yml`, section "dbt → Structure").

Columns: `bk`, `tytul`, `cena`, `powierzchnia`, `miasto`, `dzielnica`, `pierwsza_data_dodania`. Districts are a per-city variable, and the condition compares pairs: `(miasto, dzielnica) in (('Katowice', 'Dąb'), ...)`, generated with a Jinja loop (`{% do pary.append(...) %}` and `join`, so commas appear only between pairs). This way a district with the same name in another city is not recommended. The view **does not filter by date**: the `pierwsza_data_dodania = ds` filter is applied by the `send_recommendations` task.

### `gold_price_changes` (view, dbt model)
One row = one price change of a listing (key: `bk` + `data_zmiany`; the same listing can have several changes). Computed from the `apartments_silver` history with the window function `lag(cena) over (partition by bk order by dbt_valid_from, dbt_valid_to)`: each listing version is compared with the previous version of the same listing. `dbt_valid_to` breaks ties for zero-length versions (two versions with the same `dbt_valid_from`, e.g. after two runs on the same day): the `[d, d)` version came first. Without it Postgres can order tied rows arbitrarily and return false changes (e.g. 615 → 650 → 615 on the same day); this is how the `unique_combination_of_columns` test caught a bug on 2026-10-24. The `miasto` column (since 2026-11-15) allows sending price drops separately per city; it was added without changing any rows (EXCEPT in both directions on the other columns was empty, counts equal, 0 rows without a city).

Columns: `bk`, `tytul`, `dzielnica`, `data_zmiany` (`dbt_valid_from` of the version with the new price), `cena` (after the change), `poprzednia_cena`, `roznica_cen`, `roznica_cen_procentowo`.

Rules:
- phantom keys are skipped (`length(bk) <> 5`, see "Known limitations"): they produced false "changes" (13 on 5 keys),
- transitions from/to "ask for price" (`NULL`) and the first version of a listing (no previous price) are skipped,
- versions created for other reasons (title change, listing disappearing and coming back) are not price changes and are not included,
- 1 zł changes are kept: they are real price drops (e.g. 400,000 → 399,999), not artifacts.

The view **does not filter by date**: it keeps the full change history, and reports filter by `data_zmiany`. Tests: `unique_combination_of_columns` (`bk`, `data_zmiany`), `expression_is_true` (`cena <> poprzednia_cena`), `not_null` on the key and prices. As of 2026-10-23: 309 changes in 277 listings, 74% of them price drops, on average -1.63%.

### `gold_median_price_by_district` (view, dbt model)
Median price per m² in each district on each day of the history. One row = one triple (`dzien`, `miasto`, `dzielnica`): district names can repeat across cities, so the city is part of the key (also in the `unique_combination_of_columns` test).

The market state on day D is an **"as of"** (*point-in-time*) query on SCD2: listing versions with `dbt_valid_from <= D` and `dbt_valid_to > D`. The intervals are half-open, so on the day of a price change only the new version applies and each listing is counted at most once per day. Days come from a calendar (`generate_series`) from the first to the last `dbt_valid_from` in silver, and each day is joined to versions with inequalities (*range join*). The calendar ends on the day of the last run, not `current_date`: in the morning before the nightly run the model doesn't show a day the pipeline hasn't seen yet.

Columns: `dzien`, `miasto`, `dzielnica`, `liczba_ofert` (listings valid on that day, including those without a price), `mediana_ceny_m2` (`percentile_cont(0.5)`, rounded to whole złoty).

Rules:
- median instead of mean, because it is robust to outliers (shares in apartments, whole buildings),
- listings without a price (`NULL`) are excluded from the median; `nullif(powierzchnia, 0)` prevents division by zero,
- phantom keys are skipped (`length(bk) <> 5`), as in `gold_price_changes`,
- districts with fewer listings on a given day than the dbt variable `median_min_offers` (default 10) are skipped: a small sample gives an unstable median. A district near the threshold can therefore appear and disappear from the series.

Verification (2026-10-27): rows for 10-20 match a manual query in Neon (differences of 1 listing in three districts are filtered phantoms), no duplicates (`dzien`, `dzielnica`), history since 10-02 (versions carried over by migration 001). Medians from early October are computed on incomplete data (the old scraper stopped at about page 35-43, see "Known limitations"), so the listing count is understated then.

Tests: `unique_combination_of_columns` (`dzien`, `dzielnica`), `not_null` on all columns.

### `gold_time_on_market` (view, dbt model)
Median time on market of a listing (in days) per city and district. One row = one pair (`miasto`, `dzielnica`).

Computed in two steps: first one row per listing (`group by bk`), then the median per district. A listing's time on market is its last `dbt_valid_to` minus its first `dbt_valid_from` (as dates). A listing that dropped out of scraping for one night and came back therefore counts as one continuous period. The minimum is 1 day, because the snapshot (`hard_deletes: invalidate`) closes a listing in the next run at the earliest.

Columns: `miasto`, `dzielnica`, `mediana_wiszenia_ofert` (`percentile_cont(0.5)`, halves possible), `liczba_ofert` (closed listings the median is computed from).

Rules:
- **closed** listings only (no version has `dbt_valid_to` = 9999-12-31; the condition is applied per listing in `having`, not per version, because a listing that disappeared and came back has a closed version but is still active). The time on market of active listings is unknown (*right-censored* data). The listings closed so far are the ones that disappeared during the collected history, i.e. the faster ones, so the median is biased low (*selection bias*) and will grow as the history gets longer,
- listings visible from **the first day of data for their city** are skipped (CTE `start_miasta`: `min(dbt_valid_from)::date` per `miasto`; Katowice 2026-10-02, about 2000 listings): that is the state of the market on the day scraping started, not new listings. Their real start is unknown (*left-censored* data), so their time would be understated. The condition is per listing (`min(dbt_valid_from)` after `group by bk`, compared after joining with `start_miasta`), because a filter on versions would let later versions of such listings through. The first day is computed **per city**, not globally: a city added later (Sosnowiec) has its own full load, which with a global minimum would enter the median and bias it low. Verification (2026-11-13): with Katowice only, the result is identical to the old version (EXCEPT in both directions, 17 = 17 rows). Correctness for a new city follows from how the condition is built (first day per `miasto`); the first closed listings from Sosnowiec will appear in the view only after a few weeks,
- `miasto` and `dzielnica` come from `max()` over the listing's versions: 23 listings (2026-10-28) changed district between versions, and grouping by it at the listing level would cut them into pieces with understated times,
- phantom keys are skipped (`length(bk) <> 5`), as in the other history models: 17 closed phantoms, each with a time of 1 day, biased the medians low,
- districts with fewer closed listings than the dbt variable `time_on_market_min_offers` (default 10) are skipped. The threshold is separate from `median_min_offers`, because closed listings accumulate over time and this threshold is worth raising independently.

Verification (2026-10-28): 494 closed listings before the phantom filter (`count(*) = count(distinct bk)`, i.e. one listing per row), times of 1-24 days; after the filters 14 districts, 459 listings, medians of 3-13 days.

Tests: `unique_combination_of_columns` (`miasto`, `dzielnica`), `not_null` on all columns.

### `gold_offers_with_break` (view, dbt model)
Listing periods ("islands") stitched together from SCD2 versions. One row = one island of one listing (`bk`, `numer_wyspy`). A listing without gaps has one island; each further island is the listing returning after an absence longer than the dbt variable `gap_max_days` (default 4 days).

The *gaps and islands* technique, in four steps (CTEs):
1. `wersje`: for each version, the latest `dbt_valid_to` among **all** earlier versions of the listing (`max(...) over (... rows between unbounded preceding and 1 preceding)`),
2. `flagi`: `nowa_wyspa = 1` when it is the first version or the gap since that end is larger than `gap_max_days`,
3. `wyspy`: a running sum of the flags (`sum(nowa_wyspa) over (partition by bk order by dbt_valid_from)`) = island number,
4. `wyspy_zwiniete` and `przerwy`: `group by bk, numer_wyspy` with `min`/`max` of the dates, then `lag` over islands gives the gap before each island.

Columns: `bk`, `numer_wyspy` (from 1), `poczatek_wyspy`, `koniec_wyspy` (`NULL` for an active island), `dlugosc_wyspy` (days, `NULL` for an active island), `przerwa` (days of absence **before** the island, `NULL` for the first), `czy_aktywna`.

Decisions:
- the 4-day threshold comes from the gap distribution: 1-4 days account for about 1865 gaps, longer lengths only for a few dozen each (*elbow*). Shorter absences are mostly scraping gaps, including the 10-06 to 10-09 incident (a 4-day gap, see "Known limitations"), so the threshold covers it without a separate rule,
- no `lag(dbt_valid_to)` in step 1: silver has versions with the same `dbt_valid_from` (11 zero-length versions, `dbt_valid_from = dbt_valid_to`), and with a tie in `order by` the row order is non-deterministic. For `4Abhw` (versions 10-22 to 10-26 and 10-22 to 10-22, then 10-27) `lag` sometimes took 10-26 and sometimes 10-22, so the same island was sometimes one and sometimes split in two. The maximum over all predecessors does not depend on the order,
- the end of an active island is `NULL`, not the snapshot sentinel 9999-12-31: `avg()` and `percentile_cont()` skip `NULL`, while `9999` would count as thousands of years. The status is carried by `czy_aktywna`,
- phantom keys are skipped (`length(bk) <> 5`),
- listings from the first day of data (2026-10-02) are kept, but the start of their first island is the start of scraping, not of the listing (*left-censored* data).

Verification (2026-10-30, in Neon before moving to dbt): 4181 islands = the sum of the `nowa_wyspa` flags (*reconciliation*), 3716 listings = the number of islands with `przerwa is null`, `min(przerwa) = 5`; 465 listings returned after a gap. Mutation test (2026-11-02): `lag` with a forced "unlucky" tie-break (`order by dbt_valid_from, dbt_valid_to desc`) breaks the gap test; plain `lag` passed the tests because the tie happened to resolve luckily.

Tests: `unique_combination_of_columns` (`bk`, `numer_wyspy`), `expression_is_true`: `przerwa is null or przerwa > gap_max_days` (catches islands split too finely), `(przerwa is null) = (numer_wyspy = 1)`, `czy_aktywna = (koniec_wyspy is null)`; `not_null` on `bk`, `numer_wyspy`, `poczatek_wyspy`, `czy_aktywna`.

### `gold_market_flow` (view, dbt model)
Daily listing flow: how many listings entered the market, how many left and the net. One row = one triple (`miasto`, `dzielnica`, `dzien`) with at least one event. The model reads `gold_offers_with_break` (islands) and `apartments_silver` (city, district, first day of the city).

Columns: `miasto`, `dzielnica`, `dzien`, `nowe`, `znikniete`, `saldo` (`nowe - znikniete`).

Structure (CTEs):
1. `miasta`: one row per listing (`group by bk`, `max(miasto)`, `max(dzielnica)`). Joining islands directly with silver would multiply rows (*fan-out*: many versions per listing),
2. `start_miasta`: first day of data per city (the pattern from `gold_time_on_market`),
3. `nowe`: islands per `poczatek_wyspy`, without the city's first day; no `czy_aktywna` filter (an ongoing island has also entered the market, and the filter would leave only listings that have already disappeared),
4. `znikniete`: finished islands (`not czy_aktywna`) per `koniec_wyspy`,
5. `full outer join` on the three grain columns, keys and counts in `coalesce`: a day with only disappearances (or only entries) must not drop out, and the missing side must be zero, not `NULL` (otherwise `saldo` would be `NULL`).

Decisions:
- **both sides per island:** a listing returning after a gap longer than `gap_max_days` is an "entry", and each finished island is an "exit". If new listings were counted as in `gold_new_offers_by_district` (first appearance only) and disappearances per island, the net would be systematically understated,
- **disappearances from islands, not from `dbt_valid_to`:** in silver a version is also closed on a price or title change. Check (2026-11-21): 2929 of 9252 closed versions (32%) belonged to listings that were still active,
- **the city's first day is cut** on the entry side (Katowice 2026-10-02: about 2100 "new" listings against a typical 50-100 per day; *left-censored* data). Nothing needs to be cut on the exit side: nothing can disappear on the first day.

Limitations (deliberately not addressed):
- **the last days** (*right censoring*): a listing lost in the last run counts as disappeared until it comes back; once it returns within `gap_max_days`, its island is stitched together and the disappearance vanishes from the model. Numbers from the last ~4 days are therefore inflated (2026-11-21: Katowice averaged about 108 disappearances in the last 4 days against about 81 over the whole history). Possible fix: skip disappearances from days later than the last day of data minus `gap_max_days`,
- **days without events have no rows**, including days without a scraper run (10-17, 10-18 and 10-21): disappearances from those days land on the first run after the gap, and a line chart will connect neighbouring days with a straight line. Possible fix: a calendar with `generate_series` (as in `gold_median_price_by_district`),
- small districts have 0-2 events per day, so the daily net per district is noise; summing to the city level or a moving average (e.g. 7 days) on the dashboard side is easier to read.

Verification (2026-11-21, in Neon before moving to dbt): the sum of island disappearances is lower than the number of closed versions of inactive listings (6323), consistent with an island merging one or more versions.

Tests: `unique_combination_of_columns` (`miasto`, `dzielnica`, `dzien`), `expression_is_true`: `nowe + znikniete > 0` (a row only exists because of an event), `not_null` on all columns.

## Tasks of the `apartment_scrapper` DAG

| Task | Description |
|---|---|
| `extract_data` | Calls `scraping.fetch_offers()`. Returns (XCom `return_value`) a list of slimmed-down listings from the `__NEXT_DATA__` JSON (only the fields the parser needs, including investments and duplicates), and stores the number of unique apartments in XCom under the `offer_count` key. `execution_timeout` 30 min (normally about 13 min: about 6.4 s per results page, including the deliberate 5 s `PAGE_PAUSE`; Katowice 80 pages, Sosnowiec 16, Chorzów 8, Ruda Śląska 7, Siemianowice Śląskie 4, about 115 pages in total ≈ 12.3 min. The limit is about 2.4× the expected time: headroom for slow responses and retries, while a hung run doesn't hang longer than necessary. Enough for about 280 pages; recalculate when adding cities), set in `default_args` for all tasks: a hung task ends with a clear timeout. |
| `transform_data` | Calls `parsing.parse_listing_items(listings, ds)`: turns listings into dicts in the format of the old HTML parser (same keys and order), skips investments, listings without a district or city, and duplicates. Values stay raw (e.g. numbers from JSON, "Brak danych" when the floor is missing); type conversion happens in `create_staging_table`. |
| `load_data` | Writes the listings of day `ds` to `apartments_bronze` **idempotently**: `loading.offers_to_bronze_rows` builds tuples by key name, and `loading.replace_bronze_day` in a single transaction deletes all rows with `data_dodania = ds` and inserts the new ones (delete-insert). Re-running the same day (e.g. *Clear* or a manual run) replaces the data instead of adding to it; a failure midway rolls back the whole transaction. Before 2026-10-23, an upsert by `bk` + date left rows from previous runs of the same day in bronze. |
| `sanity_check_bronze` | Listing volume sanity check: compares the number of listings in bronze for day `ds` with the daily average of the previous 7 days (`sql/bronze_volume_check.sql` + `quality.check_offer_volume`). Below 50% of the average it raises `ValueError` and stops the rest of the pipeline (staging and dbt), so that a scraper failure doesn't close listings in the SCD2 history. No 7-day history = check skipped with a warning. |
| `create_staging_table` | Reads the current day's snapshot from bronze, calls `cleansing.clean_offers(df)` (filters + type conversion) and writes the result to `stg_apartments`. |
| `dbt_deps` | `dbt deps`: fetches dbt packages (`dbt_utils`) according to `package-lock.yml`. |
| `dbt_test_staging` | `dbt test --store-failures --select source:otodom.stg_apartments --target-path target_staging`: staging tests (ranges, `NULL` percentage) **before** the snapshot. An `error` stops the snapshot, so bad data doesn't enter the SCD2 history. At the start it deletes old `run_results.json` from both artifact directories, so the quality report doesn't read results of a previous run. Artifacts go to a separate `dbt/target_staging/` directory, because every dbt command overwrites `run_results.json`. |
| `dbt_snapshot` | `dbt snapshot --vars 'run_date: {{ ds }}'`: updates the `apartments_silver` history, with the run's logical date as `dbt_valid_from`. |
| `dbt_run` | `dbt run`: builds the gold models (`gold_new_offers_by_district`, `gold_recommended_offers`, `gold_price_changes`, `gold_median_price_by_district`, `gold_time_on_market`, `gold_offers_with_break`, `gold_market_flow`). |
| `dbt_test` | `dbt test --store-failures --exclude source:otodom.stg_apartments`: the remaining data tests (snapshot, gold); staging tests were already run by `dbt_test_staging`. Failing rows go to the `public_dbt_test__audit` schema. |
| `send_recommendations` | After `dbt_test` (if tests fail, recommendations are not sent, the quality report is): for each city in `CITIES` (loop over `CITIES.values()`; the hook and query text are created once before the loop, only parameters change inside it) it fetches from `gold_recommended_offers` the listings of day `ds` in that city (`AND miasto = %(miasto)s`, the 10 with the lowest price per m²), formats them with `reports.format_recommendations` and sends a separate message. `LIMIT` per city, not shared: with a shared limit the bigger city (Katowice) would crowd out the smaller ones (*starvation*). When a city has no listings, it sends a "no recommended listings … for city …" message. |
| `send_price_drops` | After `dbt_test`, in parallel with `send_recommendations` (not sent if tests fail: a failing gold test may mean wrong data in `gold_price_changes`): for each city in `CITIES` (same loop pattern as `send_recommendations`) it fetches the price drops of day `ds` from `gold_price_changes` (`roznica_cen_procentowo < 0`, `AND miasto = %(miasto)s`, the 10 largest by percentage), formats them with `reports.format_price_drops` and sends a separate message per city. |
| `report_data_quality` | After `dbt_test` (`trigger_rule="all_done"`, so also when tests fail): collects test results from `dbt/target_staging/` and `dbt/target/` (`quality.collect_failed_tests`; a directory without `run_results.json` is skipped with a warning in the log), selects `warn`/`fail`/`error` tests, fetches up to 3 failing rows from the `--store-failures` tables and sends a Telegram report with descriptions (the test's `meta.alert`) and links to listings (`quality.format_quality_report`). When all tests pass, it sends nothing. |

## `maintenance` DAG (cleanup)

A separate operational DAG (daily, `tags=["maintenance"]`), independent of `apartment_scrapper`. On failure it sends an alert via `notify_task_failure`.

| Task | Description |
|---|---|
| `cleanup_logs` | Deletes `*.log` files in `/opt/airflow/logs` older than `DAYS` (14) days (`find ... -mtime +14 -print -delete`: every deleted file is printed in the task log), then empty directories left by old runs. The age rule doesn't touch logs of running tasks (they are freshly modified), so the DAG doesn't need to be coordinated with others. |
| `cleanup_metadata_db` | `airflow db clean --clean-before-timestamp {{ macros.ds_add(ds, -14) }} --yes`: deletes run, task and XCom history older than 14 days from the Airflow metadata database. |

Note: new DAGs are paused by default (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'`), so `maintenance` has to be enabled once in the UI. Checking a single task without running the whole DAG: `docker compose exec airflow-worker airflow tasks test maintenance cleanup_logs <date>`.

## Code structure

```
dags/
├── apartment_scrapper.py     DAG definition; tasks are thin layers calling the modules
└── apartments/               business logic, independent of Airflow (except notifications)
    ├── config.py             configuration shared by modules (the CITIES list)
    ├── scraping.py           fetching results pages from Otodom
    ├── notifications.py      Telegram messages, DAG callbacks
    ├── parsing.py            parsing listings from the __NEXT_DATA__ JSON into dicts (raw values)
    ├── cleansing.py          cleansing data for staging (text → numbers)
    ├── quality.py            data quality checks (listing volume sanity check)
    ├── reports.py            text of Telegram listing reports (price drops, recommended listings)
    ├── loading.py            idempotent write to bronze (delete-insert in a transaction)
    ├── sql_loader.py         loading queries from the sql/ directory
    └── sql/                  SQL queries of the bronze layer
        ├── bronze_create.sql
        ├── bronze_delete_day.sql
        ├── bronze_insert.sql
        └── bronze_volume_check.sql
dbt/                          dbt project: silver snapshot, gold models, data tests, migrations
dashboard/                    Streamlit dashboard on the gold layer (section "Dashboard")
```

Separation rule: modules in `apartments/` don't import Airflow (exception: `notifications.py`, which reads Airflow Variables). DAG tasks only call module functions and handle XCom. This way the logic can be run and tested in plain Python, e.g.:

```bash
cd dags && python3 -c "from apartments.scraping import fetch_offers; html, n = fetch_offers(max_pages=1); print(n, len(html))"
```

### `apartments/config.py`

Configuration shared by several modules; it imports nothing, so `cleansing.py` doesn't depend on the scraper.

| Element | Description |
|---|---|
| `CITIES` | Cities to fetch (currently Katowice, Sosnowiec, Ruda Śląska, Siemianowice Śląskie, Chorzów): the key is a fragment of the Otodom URL path (`katowice`; the scraper inserts it as county, municipality and city: `slaskie/{city}/{city}/{city}`, so the pattern only works for cities with county rights; that is why e.g. Mikołów, which is in Mikołów county, was left out), the value is the city name in the data (`miasto` from `__NEXT_DATA__`, `Katowice`). The scraper iterates over the keys, `clean_offers` filters by the values. Adding a city = one line; both forms have to be checked on Otodom, because a typo in the name silently filters out all of the city's listings. |

### `apartments/scraping.py`

| Element | Description |
|---|---|
| `HEADERS`, `MAX_PAGES`, `BASE_URL` | Constants: HTTP headers (browser User-Agent), page limit (150), base URL of Otodom results. |
| `PAGE_PAUSE` | Pause before each request (5 s), so as not to put load on Otodom. |
| `fetch_page(session, page, city) -> str` | One request: `PAGE_PAUSE` pause, GET of results page `page` for city `city` (key from `CITIES`), `raise_for_status()`, returns HTML. Retries on timeouts and 429/5xx are handled by the session from `build_session()`. |
| `build_session() -> requests.Session` | HTTP session with retries (`urllib3.Retry` via `HTTPAdapter`): up to 3 retries with 2/4/8 s pauses on timeouts, connection errors and `408`/`429`/`5xx` responses (on `429`/`503` it honours the `Retry-After` header). `403` and `404` are not retried. This way a momentary timeout doesn't abort the whole scrape (an Airflow retry would start from page 1). |
| `fetch_offers(max_pages=MAX_PAGES, session=None) -> tuple[list[dict], int]` | For each city in `CITIES` (one shared session) fetches page 1, reads the pagination from it (`parsing.get_pagination`) and fetches pages `1..totalPages` (at most `max_pages`, with a warning when truncated). From each page it takes the listings from the `__NEXT_DATA__` JSON (`parsing.get_listing_items`) and slims them down (`parsing.slim_listing_item`). Pages with few listings are accepted (Otodom sometimes returns them in the middle of results). A page without `__NEXT_DATA__` aborts scraping with a `ValueError` containing the page number and city (original exception attached with `raise ... from`). After each city it logs the number of its unique apartments and, if Otodom provided `totalItems`, their percentage; at the end, the total. Returns a tuple: slimmed listings from all cities in **one** list (including investments and duplicates, also across cities, because Otodom's results for a city sometimes include listings from neighbouring ones; `parse_listing_items` removes them) and the total number of unique apartments (`estate == FLAT`). Covered by tests in `tests/test_scraping.py` (a fake session instead of the network). |

### `apartments/parsing.py`

Used by `scraping.py` (page count from `__NEXT_DATA__`, listing IDs on a page) and by the `transform_data` task. Doesn't import Airflow; covered by tests in `tests/test_parsing.py`.

| Function | Description |
|---|---|
| `get_pagination(html) -> dict` | Returns the `pagination` dict from the `__NEXT_DATA__` JSON (`totalPages`, `totalItems`, ...). Raises `ValueError` when the tag is missing. |
| `get_listing_items(html) -> list[dict]` | List of listings (`searchAds.items`) from the results page's `__NEXT_DATA__`. Raises `ValueError` when the page has no such JSON. |
| `parse_listing_item(item, ds) -> dict \| None` | Turns a JSON listing into a dict in the bronze row format (keys in bronze column order; floor and rooms from the `FLOOR_MAPPING`/`ROOM_MAPPING` enums, missing floor as "Brak danych", raw street, `Data dodania` = `ds`). `None` for listings other than `FLAT` and those without a district or city. |
| `parse_listing_items(items, ds) -> list[dict]` | Turns a list of listings into a list of bronze rows: skips `None` (investments, missing district/city) and duplicates by ID. |
| `get_listing_id(item) -> str` | Listing ID from the listing's `slug` (the part after `-ID`); one place with the ID format for both parser and scraper. |
| `slim_listing_item(item) -> dict` | Keeps only the `LISTING_FIELDS` fields in a listing (the ones `parse_listing_item` uses), so XCom doesn't carry photos, agency data etc. A missing field raises `KeyError` right away in `extract_data` (instead of a silent `None`, which for the floor would turn into "Brak danych" for every listing). A test checks that slimming doesn't change the parsing result. |

Since 2026-10-22 the pipeline parses listings from the `__NEXT_DATA__` JSON (`get_listing_items` → `slim_listing_item` → `parse_listing_items`) instead of HTML; the old HTML parser (`parse_offer(s)`, `get_apartment_id(s)`, `count_listing_items`) was removed on 2026-10-26 after four stable nights. Before the switch, a reconciliation on a sample page (2026-10-17, 54 apartments) showed all columns tracked by the snapshot matched, except one title the HTML parser didn't find; one listing present only in the HTML had a wrongly assigned ID.

### `apartments/cleansing.py`

No Airflow and no database: takes and returns a DataFrame / single values. Reading from bronze and writing to staging stays in the task (the *functional core, imperative shell* pattern).

| Function | Description |
|---|---|
| `clean_price(text) -> int \| None` | Price in złoty, rounded. |
| `clean_area(text) -> float \| None` | Area in m². |
| `clean_rooms(text) -> int \| None` | Number of rooms. |
| `clean_floor(text) -> int \| None` | Floor: ground floor = 0, `Brak danych` = -1. |
| `clean_street(text) -> str \| None` | Street without the `ul.` prefix. |
| `clean_offers(df) -> DataFrame` | Filters rows (`-` ranges, only cities from `CITIES`), applies the `clean_*` functions to columns (`Series.map`), drops `id` and `data_dodania`, resets the index. |

Detailed rules: section "Data cleansing (staging)". Note: a measurement showed that `map` with Python functions on ~3000 rows is as fast as the vectorised pandas version (about 3 ms), so the version easier to test was chosen.

### `apartments/sql_loader.py` and `apartments/sql/`

SQL queries live in separate `.sql` files (syntax highlighting, they can be run by hand in the Neon console). `%(data)s`-style parameters stay in the files and are substituted by `hook.run(..., parameters=...)`. Short queries (the `SELECT` in `create_staging_table`, `send_recommendations` and `send_price_drops`) stayed in the task code. Silver and gold SQL is in the dbt project.

| Element | Description |
|---|---|
| `SQL_DIR` | The `apartments/sql/` directory, resolved relative to the module file (`Path(__file__)`), not the process's current directory. This way it works in the Airflow worker regardless of where the process started. |
| `load_sql(name, directory=SQL_DIR) -> str` | Returns the contents of `directory/name` (UTF-8). Raises `FileNotFoundError` when the file is missing, and `ValueError` with the file name when the file is empty or whitespace only (instead of Postgres's less readable `can't execute an empty query`). The `directory` parameter is for tests (`tmp_path`). |

### `apartments/quality.py`

| Function | Description |
|---|---|
| `check_offer_volume(today, avg_7d, min_ratio=0.5) -> None` | Raises `ValueError` when `today < min_ratio * avg_7d` (a result exactly at the threshold passes). The message includes the listing count, average and threshold, because it ends up in a Telegram alert. With `avg_7d is None` (no history) it skips the check with a warning. The average comes from SQL as a `float` (`::float`), because Postgres `numeric` is a `Decimal` in Python, which can't be multiplied by a `float`. |
| `find_failed_tests(run_results, manifest) -> list[dict]` | Joins dbt artifacts by `unique_id` and returns tests with status `warn`/`fail`/`error` as dicts with `description` (from `config.meta.alert`, falling back to the test name), `status`, `failures`, `relation_name`. Entries other than tests (e.g. models after a `dbt run` error, `unique_id` without the `test.` prefix) are skipped: their failure is reported by the task alert, and sample rows can only be fetched from test tables. Empty list when everything passed. |
| `collect_failed_tests(target_dirs) -> list[dict]` | For each dbt artifact directory (`--target-path`) loads `run_results.json` and `manifest.json` and calls `find_failed_tests`; combines the results in directory order (staging first). A directory without `run_results.json` is skipped with a `WARNING` in the log, including the path, so missing files (e.g. dbt crashed before writing, wrong path) don't look like "all tests passed". |
| `format_quality_report(ds, problems, examples, max_examples=MAX_EXAMPLES) -> str` | Builds the message: a header with the date and number of problems, for each problem its description, status and row count, and at most `max_examples` links to listings (only rows with `bk`). Truncates to `MAX_TELEGRAM_LENGTH` (4096, Telegram's limit) and ends with `…` if truncated. |

### `apartments/loading.py`

| Element | Description |
|---|---|
| `BRONZE_KEYS` | Keys of the `parse_listing_item` dict in the order of the columns in `sql/bronze_insert.sql`. Both lists must match. |
| `offers_to_bronze_rows(offers) -> list[tuple]` | Builds tuples for `INSERT` by key name (`BRONZE_KEYS`), so the key order in the dict doesn't matter. Missing key → `KeyError` (instead of silently shifting values into the wrong columns, which bronze's text columns would accept). |
| `replace_bronze_day(conn, rows, ds) -> None` | In one psycopg2 transaction (`with conn:`): `DELETE` of day `ds` (`sql/bronze_delete_day.sql`), then `executemany` with `sql/bronze_insert.sql`. Success = commit, exception = rollback (bronze unchanged) and the exception propagates to Airflow. The caller closes the connection (`load_data`, `finally`). |

Tests in `tests/test_loading.py` use `tests/fake_db.FakeConnection`, which records the operations performed (`execute`, `executemany`, `commit`/`rollback`) instead of connecting to a database: they check the order (first `DELETE`, then `INSERT`), commit on success and rollback without commit when `INSERT` fails.

### `apartments/reports.py`

| Function | Description |
|---|---|
| `format_price_drops(ds, drops, city) -> str` | Text of the price drop message for day `ds` in city `city`: a header, then one line per drop (`district: old -> new zł (percent) link`). `drops` are rows from `gold_price_changes` as dicts (`get_pandas_df(...).to_dict("records")`). Prices come from the database as `float` (`double precision`), so they are converted to `int` before formatting with a thousands separator; the percentage comes from the model column (single source of truth). Empty list → "Brak obniżek z dnia ... dla miasta ..." ("no price drops on ... for city ..."). No Airflow imports, covered by tests in `tests/test_reports.py`. |
| `format_recommendations(ds, offers, city) -> str` | Text of the recommended listings message for day `ds` in city `city`: a header, then one line per listing (`district -> link`) in input order (SQL does the sorting). `offers` are dicts (`to_dict("records")`), not tuples from `get_records`: access by column name, so a new column in the `SELECT` breaks nothing. Empty list → "Brak polecanych ofert z dnia ... dla miasta ..." ("no recommended listings on ... for city ..."). Tests: 0/1/many listings; the many-listings test has different `bk` and districts to catch a bug like `offers[0]` instead of `offer` (verified with a mutation). `ds` and `city` are both `str`, so they're easy to swap in a call without an error. |

### `apartments/notifications.py`

| Function | Description |
|---|---|
| `current_time_pl()` | Returns the current time in the `Europe/Warsaw` time zone as `HH:MM:SS` (Airflow containers run in UTC). |
| `send_telegram(text, chat_ids_variable="telegram_id") -> None` | Sends a message via the Telegram Bot API to the recipients in the Airflow Variable named `chat_ids_variable` (one or more comma-separated chat IDs; spaces around IDs are ignored). When that variable doesn't exist, it sends to `telegram_id`. Raises an exception on an HTTP error. Messages are sent one by one, so an error with one recipient stops sending to the next ones (earlier ones have already received it). |
| `notify_success(context)` | DAG success callback (called only when all tasks passed, so it also means the sanity check and dbt tests passed). Sends the date `ds`, the time, and the number of listings in bronze for the run day and the 7-day average (XCom `today` / `avg_7d` from `sanity_check_bronze`); with no history, it says "brak historii" ("no history") instead of the average. |
| `notify_task_failure(context)` | **Task** failure callback (`default_args`, works for every task). Sends the date `ds`, the time, the `task_id` and the exception message from the context (`context.get("exception")`), so the details come from the given task's exception message. |

## Data cleansing (staging)

The rules are implemented in `dags/apartments/cleansing.py` (`clean_*` functions, covered by tests in `tests/test_cleansing.py`). A missing value in bronze (`None`) gives `NULL` in staging.

| Column | Source format | Rule | Missing / unknown format |
|---|---|---|---|
| `cena` (price) | `1 339 038,30 zł` (the thousands separator is a non-breaking space `\xa0`) | keep digits and the decimal separator, comma → dot, round to whole złoty (`round`, i.e. banker's rounding: `100,50` → 100), `int` | `NULL` (e.g. "Zapytaj o cenę"), with a warning in the log |
| `powierzchnia` (area) | `128,63 m²` | comma → dot, keep digits and the dot, `float` | `NULL`, with a warning |
| `pokoje` (rooms) | `6 pokoi` | digits only, `int` | `NULL`, with a warning |
| `piętro` (floor) | `parter`, `3 piętro`, `10+ piętro`, `Brak danych` | `parter` (ground floor, case-insensitive) → 0, `Brak danych` → -1, otherwise digits only | -1; for an unknown format (e.g. "suterena", basement) also a warning in the log |
| `ulica` (street) | `ul. Michała Ossowskiego` | remove the `ul.` prefix at the start and whitespace at the edges | `NULL` |

Row filters (applied to the raw text, **before** cleaning the values):
- listings whose `powierzchnia` or `pokoje` contain `-` are rejected (developer investments with ranges, e.g. `40-65 m²`; after cleaning they would give `4065.0`),
- only listings from cities in `CITIES` are kept (`config.py`; currently five cities),
- the `id` and `data_dodania` columns are dropped.

> Any change to the cleansing rules changes the values compared in SCD2, so on the next run all affected listings will be treated as "changed". After such a change during testing, the simplest option is to clear `apartments_silver` (`TRUNCATE`) and rebuild the history from scratch.

## Getting started

1. Copy the configuration file and fill in the values:
   ```bash
   cp .env.example .env
   ```
   - `AIRFLOW_UID`: the output of `id -u`
   - `AIRFLOW_FERNET_KEY`: the key used to encrypt Airflow secrets (generation instructions in `.env.example`). **Keep a copy of the key.** Without it Airflow can't decrypt stored passwords.
   - `NEON_HOST`, `NEON_USER`, `NEON_PASSWORD`, `NEON_DB`: Neon database connection details (Neon panel → Connection details), used by dbt in the container.
2. Start Airflow:
   ```bash
   docker compose up -d
   ```
3. In the Airflow UI (http://localhost:8080) configure:
   - **Admin → Connections:** `my_postgres_conn` (Postgres type, details from the Neon panel, Extra: `{"sslmode": "require"}`)
   - **Admin → Variables:** `telegram_api_token` (token from @BotFather), `telegram_id` (chat ID for alerts and the quality report), optionally `telegram_offers_chat_ids` (comma-separated chat IDs of listing recipients, e.g. `111,222`; without this variable listings go to `telegram_id`). Every recipient has to message the bot first (e.g. `/start`), because a bot can't start a conversation.
4. Enable the `apartment_scrapper` DAG.

Tables and views are created automatically on the first run.

**This configuration is meant for local use only.** `docker-compose.yaml` uses the default passwords from the official Airflow file (`airflow`/`airflow` for the local metadata database and the UI admin account). Before exposing Airflow on a server reachable from the network, change them (the `_AIRFLOW_WWW_USER_PASSWORD` and `POSTGRES_PASSWORD` variables and the connection URLs in compose) and don't expose port 8080 publicly.

Airflow example DAGs are disabled (`AIRFLOW__CORE__LOAD_EXAMPLES: 'false'` in `docker-compose.yaml`), so the UI shows only `apartment_scrapper` and `maintenance`. Changes to environment variables in compose require `docker compose up -d` so the containers are recreated with the new configuration.

## Dashboard (Streamlit)

A local dashboard on the gold views, in the `dashboard/` directory. It runs only locally: listing data is not published (see the scraping note at the top).

| File | Description |
|---|---|
| `app.py` | The Streamlit "shell": database connection (`st.connection`, query results cached for an hour), city selection (`st.selectbox`) and three sections: new listings per district (slider for the number of days, bar chart), median time on market per district (bar chart with the listing count in the label; a message instead of a chart when no district in the city exceeds the `time_on_market_min_offers` threshold) and the daily median price per m² (district selection, line chart). |
| `data_prep.py` | Pure functions on DataFrames, without Streamlit (the same split as the DAG and `dags/apartments/`), covered by tests in `tests/test_data_prep.py`. |
| `.streamlit/secrets.toml.example` | Template for login details; the `secrets.toml` copy is ignored by git. |

**City selection:** one `st.selectbox` below the title, followed immediately by a `df[df["miasto"] == miasto]` filter on all three DataFrames (overwriting the same variables, so the sections below, including the district list in the multiselect, only see the selected city). Functions in `data_prep.py` know nothing about cities: they receive already-filtered data. `selectbox`, not `multiselect`, because district names can repeat across cities and the lines on the median chart would merge. The options come from the data (`gold_new_offers_by_district`), not from `CITIES`: the dashboard shows what is in the database, doesn't depend on the Airflow code, and a new city appears in this view after its first run (in `gold_time_on_market` only after enough closed listings).

`new_offers_last_days(df, days) -> DataFrame`: sums new listings (`gold_new_offers_by_district`) per district over the last `days` days, counted from the latest `najst_data` in the data (not from today's date, so that in the morning before the nightly run the window doesn't include a day with no data). The window covers exactly `days` days (`days=7` with a last day of 10-26 is 10-20 to 10-26). It converts dates itself (the database returns `datetime.date`, an `object` column in pandas) on a copy, so it doesn't modify the DataFrame passed in. Returns the `dzielnica`, `liczba_ofert` columns, descending. No validation of `days < 1`: the only caller is a slider with a minimum of 1 (validation at the system boundary); `days <= 0` gives an empty result.

`top_districts_by_offers(df, n) -> list[str]`: from the `gold_median_price_by_district` view, returns the `n` districts with the most listings on the last day of data (`max(dzien)`). Used as the default selection (`default`) in `st.multiselect`, so it returns a list, not a DataFrame. Each district has one row per day (test `unique_combination_of_columns(dzien, miasto, dzielnica)`; the dashboard passes data already filtered by city), so sorting without `groupby` is enough. When there are fewer than `n` districts, it returns all of them (no error).

Median chart: the selectable list (`options`) is all districts from the **whole** view, not just the last day. A district that dropped below the `median_min_offers` threshold on a given day disappears from the view for that day, but its history can still be selected. By default the 3 districts from `top_districts_by_offers` are selected, computed from the data rather than hard-coded: a `default` outside `options` ends with a `StreamlitAPIException`. An empty selection shows a message (`st.info`) instead of an empty chart. The data is in long format (row = day × district), so `st.line_chart(..., color="dzielnica")` draws one line per district.

`duration_offer_label(df) -> DataFrame`: adds a `etykieta` (label) column to the `gold_time_on_market` result in the format `Bogucice (n=70)`, where `n` is the number of closed listings the median is computed from. The chart uses it as the X axis (`x="etykieta"`), so each bar shows the sample size: a median from 11 listings is less certain than one from 74. Works on a copy (doesn't modify the DataFrame passed in).

Time on market chart: bars sorted descending by median, with a caption under the header about the model's limitation (only listings that have already disappeared are counted, see `gold_time_on_market`). The empty-selection guard in the median price section is `if/else`, not `st.stop()`: `st.stop()` stops the whole script, so it would also hide the sections below.

**Permissions:** the dashboard connects with a read-only `dashboard_reader` role (principle of least privilege). The role is created once with SQL (not in the *Roles* tab of the Neon console, because roles created there get `neon_superuser`):

```sql
create role dashboard_reader with login password '<password>';
grant usage on schema public to dashboard_reader;
```

`SELECT` on the gold views is granted by dbt (`+grants` in `dbt_project.yml`) on every `dbt run`, because a recreated view loses manually granted permissions. The role must exist **before** the first `dbt run` with this configuration, otherwise `dbt run` fails. Access to other tables (e.g. `apartments_bronze`) ends with `permission denied`.

**Running it:**

```bash
pip install -r requirements-dev.txt -r requirements-dashboard.txt
cp dashboard/.streamlit/secrets.toml.example dashboard/.streamlit/secrets.toml   # fill in the details
cd dashboard && python -m streamlit run app.py                                  # http://localhost:8501
```

`python -m streamlit` instead of plain `streamlit`, to run Streamlit from the active venv (another installation, e.g. from Anaconda, doesn't have the `psycopg2` driver). Streamlit looks for `.streamlit/secrets.toml` relative to the current directory, hence `cd dashboard`.

## dbt

The silver and gold layers and the data tests live in the dbt project in the `dbt/` directory (dbt Core with the `dbt-postgres` adapter, Neon database). In Airflow dbt is run by the `dbt_deps`, `dbt_test_staging`, `dbt_snapshot`, `dbt_run` and `dbt_test` tasks.

### Docker image (dbt in the Airflow containers)

The Airflow containers run on a custom `apartments-airflow:dev` image (`Dockerfile` in the root directory), built with `docker compose up -d --build`:

- the base is `apache/airflow:2.10.1`,
- dbt is installed in a **separate** venv `/opt/dbt_venv` (from `requirements-dbt.txt`), because its dependencies conflict with Airflow's; invocation: `/opt/dbt_venv/bin/dbt ...`,
- `git` is also installed (required by `dbt debug` / `dbt deps`).

In `docker-compose.yaml`:

| Setting | Purpose |
|---|---|
| `image: apartments-airflow:dev` + `build: .` | compose builds the image from the `Dockerfile` and gives it this name (doesn't overwrite the official `apache/airflow`) |
| volume `./dbt:/opt/airflow/dbt` | the dbt project is visible in the containers without rebuilding the image |
| `DBT_PROFILES_DIR=/opt/airflow/dbt` | dbt reads `dbt/profiles.yml` from the repo (no passwords, only `env_var`) |
| `NEON_HOST`, `NEON_USER`, `NEON_PASSWORD`, `NEON_DB` | connection details from the main `.env` (ignored by git, `KEY=value` format); set only in `airflow-worker`, because with `CeleryExecutor` tasks are executed by the worker. When switching to `LocalExecutor` they have to be moved to the scheduler |

Check: `docker compose exec airflow-worker bash -c "cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt debug"`.

### Installation (local)

```bash
python3.12 -m venv .venv            # Python 3.12, as in the Airflow image
source .venv/bin/activate
pip install -r requirements-dev.txt -r requirements-dbt.txt
```

dbt has a separate dependency file (`requirements-dbt.txt`), because its dependencies conflict with Airflow's (the `dag-import` CI job installs Airflow with a constraints file).

### Database connection

The profile lives outside the repo, in `~/.dbt/profiles.yml`, and contains no passwords, only references to environment variables:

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

Keep the variable values in `dbt/.env` (the file is ignored by git) as `export NEON_HOST=...` lines and load them with `source dbt/.env`. Connection check: `cd dbt && dbt debug`.

### Structure

| Element | Description |
|---|---|
| `models/sources.yml` | the `otodom.stg_apartments` source (loaded by Airflow, dbt doesn't create it) with range tests |
| `snapshots/apartments_snapshot.yml` → `apartments_silver` | listing history (SCD2) |
| `models/gold/` | gold models, materialised as views (`+materialized: view` in `dbt_project.yml`) |
| `gold_new_offers_by_district` | number of listings that appeared for the first time, per city, district and day (`ref('apartments_silver')`, dates as `dbt_valid_from::date`) |
| `gold_recommended_offers` | new, unchanged listings matching the search criteria (source of notifications) |
| `gold_price_changes` | listing price changes from the SCD2 history (`lag` window function) |
| `gold_median_price_by_district` | median price per m² per city, district and day (calendar + "as of" query); listing count threshold: the `median_min_offers` variable |
| `gold_time_on_market` | median time on market of closed listings per city and district; listing count threshold: the `time_on_market_min_offers` variable |
| `gold_offers_with_break` | listing periods (gaps and islands on SCD2); gap threshold: the `gap_max_days` variable |
| `gold_market_flow` | daily listing entries and exits (on islands from `gold_offers_with_break`) and the net per city, district and day |
| `macros/snapshot_get_time.sql` | overrides the snapshot time with the `run_date` passed from Airflow (`ds`); without it, uses the current time |
| `migrations/` | one-off data change scripts (run by hand in a transaction, with the DAG paused) |

Local run: `dbt build --vars 'run_date: <date>'` (snapshot → models → tests in graph order) or individually `dbt snapshot`, `dbt run --select <model>`, `dbt test`.

The recommendation criteria are dbt variables in `dbt_project.yml` (`vars`), not values hard-coded in SQL:

| Variable | Meaning |
|---|---|
| `recommended_min_price`, `recommended_max_price` | price range in zł |
| `recommended_min_area`, `recommended_max_area` | area range in m² |
| `recommended_districts` | dict: city (name as in the `miasto` column) → list of districts; e.g. `Katowice: ['Dąb', ...]`, `Sosnowiec: ['Pogoń', ...]`. Copy names from the data (`select distinct dzielnica ... where miasto = ...`): `in` compares whole strings, so e.g. `'Zagórze'` instead of `'Zagórze Północ'` silently yields no recommendations |

One-off change without editing the file: `dbt run --select gold_recommended_offers --vars '{recommended_max_price: 500000}'`.

The number of rooms is not a criterion (since 2026-11-15): with one budget for all cities, price and area are what matter, and the 3-room condition rejected most listings (159 of 742 in silver matching on price and area). At 40-55 m², 2-room apartments now dominate.

### `apartments_silver` snapshot (SCD2)

Listing history built by dbt from the `stg_apartments` source. Mapping to the hand-written SCD2 from `dags/apartments/sql/silver_*.sql`:

| Hand-written SCD2 | dbt snapshot |
|---|---|
| key `bk` | `unique_key: bk` |
| column comparison (`IS NOT DISTINCT FROM`) | `strategy: check`, `check_cols`: cena, tytul, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro |
| `valid_from` / `valid_to` | `dbt_valid_from` / `dbt_valid_to` (`timestamp`) |
| `valid_to = '9999-12-31'` for the current version | `dbt_valid_to_current: "'9999-12-31'::timestamp"` |
| closing listings that disappeared from staging | `hard_deletes: invalidate` |

The `check` strategy, not `timestamp`: Otodom doesn't provide a listing modification date, and the fetch date changes every day for every listing, so a change can only be detected by comparing values.

> Version date: the `snapshot_get_time` macro uses the `run_date` variable (in the DAG, `{{ ds }}`), so `dbt_valid_from` is the run's logical date and a backfill writes history under the correct day. A manual `dbt snapshot` without `run_date` uses the current time.

### Migrations

The snapshot first run on 2026-10-08 had no history before that date (cold start): all listings would have looked "new" on the day of the first run. **001: history into the snapshot.** The history was carried over once from the old (hand-built) silver with the `dbt/migrations/001_silver_history_to_dbt_snapshot.sql` script:

- mapping: `valid_from` → `dbt_valid_from` and `dbt_updated_at`, `valid_to` → `dbt_valid_to` (cast `date` → `timestamp`), `dbt_scd_id = md5(bk || '|' || dbt_updated_at)`, i.e. the same formula dbt uses,
- 5 zero-length versions (`valid_from = valid_to`), created by re-running the DAG on the same day, were skipped. The interval `[d, d)` covers no day, and such rows would give duplicate `dbt_scd_id`s,
- the script runs in a transaction with checks (row count, number of current versions, `dbt_scd_id` uniqueness); `COMMIT` is run manually after checking the results. A backup `apartments_silver_dbt_backup` was made before the migration,
- post-migration verification: `dbt test` and the next `dbt snapshot` passed without errors,
- the script is repeatable (`TRUNCATE` + `INSERT`): on 2026-10-13 it was run again (with the DAG paused, with a backup `apartments_silver_dbt_backup_20261013`) to remove versions written during testing with the run time instead of `ds`, and to start the parallel mode from an identical state,
- comparing the `gold_new_offers_by_district_dbt` model (on the snapshot) with the old `gold_new_offers_by_district` view (`EXCEPT` in both directions) showed 5 differences, each by 1 listing, on October 2, 5 and 7. This is a bug in the **old** view: listings with a zero-length version have two rows with the same `valid_from` in `apartments_silver`, so the `JOIN` on `valid_from = najst_data` counted them twice (`count(*)`). The dbt model counts them once and is correct. Reports from before the switch to dbt may be inflated on those days.

**002: zero-length versions** (`002_remove_zero_length_versions.sql`, 2026-10-15). Removed 5 versions with `dbt_valid_from = dbt_valid_to` created by three runs with the same `ds` on 10-14. Backups: `apartments_silver_dbt_backup_20261015`, `apartments_silver_backup_20261015` (hand-written SCD2).

**003: switchover** (`003_switch_to_dbt_silver.sql`, 2026-10-15, with the DAG paused, in one transaction): `apartments_silver` → `apartments_silver_legacy`, `apartments_silver_dbt` → `apartments_silver`, removal of the old gold views and the `*_dbt` models. Migration 001 was **not** run again, because after the 10-14 mismatch the dbt history was more correct than the hand-built one. `apartments_silver_legacy` stays as an archive until stability is confirmed.

### dbt packages

`dbt/packages.yml` declares the `dbt-labs/dbt_utils` package (range `>=1.3.0, <2.0.0`), and `dbt/package-lock.yml` pins the installed version (1.4.1). Packages are fetched by `dbt deps` into `dbt_packages/` (ignored by git). In the DAG this is done by the `dbt_deps` task at the start of the dbt path, because the `dbt/` directory is mounted as a volume and packages from the image would be hidden by it. These are dbt packages (SQL macros/tests), not Python ones: they don't go into `requirements-*.txt`.

### Data tests (dbt)

Run with `dbt test` (in the `dbt/` directory). The tests check the data in the database, not the code:

| Test | Kind | What it checks |
|---|---|---|
| `not_null` on `bk` in `apartments_silver` | generic (YAML in `snapshots/apartments_snapshot.yml`) | every listing version has a key |
| `unique` on `bk` with `where: dbt_valid_to = '9999-12-31'` | generic with a filter | each listing has at most one current version (the equivalent of `UNIQUE(bk, valid_to)` in the hand-written SCD2) |
| `tests/assert_bk_unique_current_versions.sql` | singular (custom query returning failing rows) | the same as above; an example of a singular test |
| `unique` on `stg_apartments.bk` | generic, on the source | each listing appears in staging once. The snapshot requires a unique `unique_key`; a duplicate (e.g. the same listing in the results of two cities, if it slipped past the deduplication in `parse_listing_items`) could create two current versions in silver. An error stops the snapshot |
| `dbt_utils.accepted_range` on `stg_apartments` (`cena`, `powierzchnia`, `pokoje`) | generic from the `dbt_utils` package, on the **source** | ranges: price 100k–10M zł, area 10–250 m², rooms 1–10. `warn_if: ">0"` (unusual listings, e.g. shares, only warn), `error_if: ">30"` for price (since 2026-11-22, previously 20; mass violations = a likely parsing error, blocks). `NULL` passes the test (a missing value is a separate problem) |
| `dbt_utils.accepted_range` on `stg_apartments.piętro` | generic, on the source | -1–10, `severity: error` without a threshold: an out-of-range value can only come from a bug in `clean_floor` |
| `null_percent_below` on `stg_apartments` (`cena` < 5%, `powierzchnia` < 2%, `pokoje` < 2%) | custom generic (`tests/generic/null_percent_below.sql`), on the source | the share of `NULL`s in the column; occasional gaps are normal (e.g. "ask for price", about 1.7% of listings), a jump above the threshold means a site change or a parser bug. Exceeding it = `error`, which stops the snapshot |
| `dbt_utils.expression_is_true` `LENGTH(bk) = 5` on `stg_apartments` | generic from `dbt_utils`, at the **table** level (at the column level `dbt_utils` prepends the column name to the expression, so a function on the column won't work) | the listing key has exactly 5 characters (as of 2026-10-21: all valid Otodom IDs, e.g. `4DjOC`). A different length means a phantom key from the HTML parser (see "Known limitations"). `severity: warn`: a few phantoms a day don't block the snapshot, and they go into the quality report |

Tests on the `stg_apartments` source are run by the `dbt_test_staging` task (before the snapshot, artifacts in `dbt/target_staging/`), the rest by the `dbt_test` task (artifacts in `dbt/target/`). Locally: `dbt test --select source:otodom.stg_apartments` and `dbt test --exclude source:otodom.stg_apartments`.

## Tests

Unit tests for the `dags/apartments/` modules (without Airflow and without the network) live in `tests/`.

```bash
pip install -r requirements-dev.txt
python3 -m pytest          # all tests
python3 -m pytest -v       # with each test's name
```

The tests run automatically in **GitHub Actions** (`.github/workflows/tests.yml`) on every push and pull request, on Python 3.12 (the same version as in the Airflow image). Dependencies are installed only from `requirements-dev.txt`, so every library imported by the modules in `dags/apartments/` must be listed there.

The tests don't connect to the internet: `tests/test_scraping.py` passes a fake session to `fetch_offers` (`FakeSession`, consecutive HTML pages from a list) and disables `time.sleep` via `monkeypatch`. The `fake_otodom` helper also blocks `build_session`, so a test that forgets to pass a session fails instead of connecting to Otodom.

`pytest.ini` adds `dags/` to `sys.path` (Airflow does the same), which is why tests import `from apartments.parsing import ...`.

## Known data characteristics

These are deliberately **not** filtered in staging (silver should reflect the market; a filter is added in a specific gold model, like the criteria in `gold_recommended_offers`). Range tests flag them as warnings:

- **shares in apartments** (e.g. a 1/6 share for about 38k zł): very low prices,
- **investment projects / whole buildings** with one large area (e.g. 500 m²),
- **listings without a price** ("Zapytaj o cenę", ask for price): `cena` = `NULL`, a few dozen per day,
- **floor 10 means 10 or higher**: Otodom shows higher floors as "> 10", so the exact floor can't be read.

Reports computing averages (e.g. price per m² per district) should filter these cases out.

**Related listings under different `bk`s (business duplicates).** The same apartment is sometimes listed several times, e.g. by several agencies under an open agreement. `bk` is unique, so no key test detects this. The `dbt/analyses/price_changes_duplicates.sql` analysis looks for pairs of listings that changed price **on the same day from the same amount to the same amount** (a self-join of `gold_price_changes`, the `a.bk < b.bk` condition yields each pair once). Comparing by attributes (rooms, area) doesn't work: the first pair found (`4Bx91` / `4BxbR`) had different rooms and area, but the same price and almost the same photos.

Result (2026-11-03): 9 matching price changes in 8 pairs (about 0.4% of listings), 1 pair with different districts (neighbouring Śródmieście / Zawodzie). Manual check of 4 pairs in the listings:
- 2 duplicates (the same apartment, e.g. the same renderings at two sellers),
- 1 undecided (`4DuJn` / `4DuZB`: different sellers and photos, everything else identical; an open agreement or identical units),
- 1 non-duplicate (`4AwHM` / `4x65X`: two apartments from one investment on different floors, one from the primary market and one from the secondary, despite two shared price drops).

The method detects listings with a **shared price source** well (the same owner, developer or price list), but doesn't settle whether it's **the same apartment** (about 2 of 4). That's why listings are **not deduplicated**: automatic removal would throw out real, separate listings, and at this scale the effect on medians is negligible. Matching drops by round amounts in a popular segment (e.g. 349,000 → 339,000) are weaker evidence, because they happen by chance; unusual amounts (1,489,000 → 1,340,000) are stronger. Observation: pairs listed at the same time have close `bk`s (e.g. `4DuJn` / `4DuZB`), suggesting that Otodom assigns IDs sequentially; this is a hint for manual review, not a rule. To be re-evaluated when the number of pairs grows significantly.

**Psychological pricing (charm pricing).** The thousands digit of the price (`floor(cena / 1000)::int % 10`) in current listings (one version per listing, no phantoms and no listings without a price; 2142 listings, 2026-11-04) is far from uniform (~10% per digit):

| digit | 9 | 0 | 5 | 4 | 8 | 7 | 6 | 3 | 2 | 1 |
|---|---|---|---|---|---|---|---|---|---|---|
| % of listings | 32.6 | 20.7 | 13.2 | 5.8 | 5.7 | 5.0 | 4.7 | 4.6 | 4.0 | 3.6 |

One in three listings ends in "…9,000" (399,000 instead of 400,000), one in five is round, and the rarest is one, i.e. a price just above a threshold (401,000). Consequences for analyses: prices cluster just below round amounts, so thresholds like "up to 450k" (`recommended_max_price`) include many listings right at the edge; and a matching drop to "…9,000" in two listings is weak evidence of a duplicate (see above). Query: `dbt/analyses/charm_pricing.sql`. Computed on current versions, because all SCD2 versions would count listings with multiple price drops several times, and those usually land on 9.

**SCD2 versions that aren't a listing change.** The snapshot creates a new version when any of the 8 `check_cols` columns changes. The `dbt/analyses/snapshot_version_artifacts.sql` analysis compares each version with the previous one (`lag` over the columns, `is distinct from`, so that a `NULL` → value change also counts) and singles out **artifacts**: versions that touch the previous one (`dbt_valid_from` = previous `dbt_valid_to`) while no column changed. As of 2026-11-04: 428 artifacts on 8 days, all up to 10-22:

| period | days | artifacts | cause |
|---|---|---|---|
| hand-written SCD2 (until 10-14) | 10-05, 07, 12, 13, 14 | 349 | repeated runs on the same day; migration 001 removed zero-length versions, leaving "seams" where a listing was closed and reopened |
| switch to dbt | 10-15 | 51 | migration day |
| dbt snapshot | 10-16, 10-22 | 28 | repeated runs during pipeline changes (10-22: rollout of the JSON parser) |

Example: `4u8YP` has a version `[10-13, 10-14)` identical in all columns to the previous `[10-09, 10-13)`. Mechanism: a run reached the snapshot with incomplete data and closed the listing with date `ds`, and a re-run with the same `ds` opened it again (`dbt_valid_from` is `ds`, not wall-clock time). Re-running is therefore safe when the first attempt **did not reach** `dbt_snapshot` (e.g. 2026-11-02: `extract_data` failed due to no internet connection, *Clear* produced no artifact). Artifacts don't break "state on a day" queries, islands or `gold_price_changes` (test `cena <> poprzednia_cena`), but they inflate any statistic on the number of changes. The same mechanism produces **zero-length versions** (`dbt_valid_from = dbt_valid_to`): 11, including 1 phantom, created after migration 002, which removed the earlier ones: 3 from 10-15 (migration day), 2 from 10-16 and 6 from 2026-10-22 (rollout of the JSON parser), i.e. on the same days as the artifacts. New zero-length versions are caught by the `dbt_valid_from < dbt_valid_to` test in `apartments_snapshot.yml` (`severity: warn`, with a `dbt_valid_from > '2026-10-22'` filter so it doesn't report known cases).

**The parser change on 2026-10-22 as a data change.** On that day 184 versions changed columns (usually 10-70 per day), mostly `ulica`: 86 changes compared with 2 the day after. The HTML parser didn't provide the street for some listings (`NULL`), while the `__NEXT_DATA__` JSON does (e.g. `NULL` → `Gdańska`); some streets also changed their spelling (`Marii Skłodowskiej-Curie` → `M. Curie-Skłodowskiej`). The snapshot treated these as listing changes, so 10-22 has an artificially high number of new versions. The `ulica` column is text entered by sellers (e.g. `al.Korfantego`, `Aleja Wojciecha Korfantego`, `skwer Skwer Roberta Oszka`, `Osiedle Ligota Park!!!`), so without normalisation it isn't suitable for grouping or joining.

**The primary market is already in the data.** Otodom search results include some developer listings (e.g. `4AwHM`), so the data isn't purely the secondary market, even though the scraper doesn't fetch primary market listings separately.

**Templated titles are not the primary market.** Some listings have titles from a single generator: `2-pokojowe mieszkanie 46m2 + balkon Bezpośrednio` ("2-room apartment 46m2 + balcony Direct"), with rotating suffixes (`Bezpośrednio` / `Bez Prowizji` / `Bez Pośredników`: direct / no commission / no agents) and `apartament inwestycyjny` / `lokal` variants. The templates were found by replacing digits in the title with `#` (`regexp_replace`) and grouping by that "skeleton"; the exact skeleton split one family into a dozen groups, so counting uses the pattern `^\d+-pokojow[ey] (mieszkanie|apartament inwestycyjny|lokal) \d+m2`. A looser pattern (`^\d+-pokoj`) also caught hand-written titles (`3-pokojowe mieszkanie po remoncie`), while a stricter one missed variants from the same generator. The `dbt/analyses/templated_listing.sql` analysis combines the template with a second signal: a price that doesn't end in 000 (`cena % 1000 <> 0`). As of 2026-11-06 (2177 current listings):

| group | listings | non-round price | no price |
|---|---|---|---|
| templated | 338 (15.5%) | 82.8% | 7.4% |
| not templated | 1839 | 31.1% | 0.05% |

The signals are strongly related, but the hypothesis "these are developer listings" **was not confirmed**: in a random sample of templated listings with a non-round price, 0 of 5 had "pierwotny" (primary) in the *Market* field on Otodom. It is probably one large seller with a listing system (e.g. a company buying and reselling apartments), but this wasn't verified (a sample of 5 listings, no seller data). Possible impact: one seller with ~15% of listings can shift district price medians (`gold_median_price_by_district`).

## Known limitations and plans

- **The first day of a new city** (Sosnowiec: 2026-11-13; Chorzów, Ruda Śląska and Siemianowice Śląskie: 2026-11-21) is a full load: all active listings enter the database on one day, so `gold_new_offers_by_district` shows a jump in "new listings" that isn't new supply (*left-censored* data, like 2026-10-02 for Katowice). `gold_time_on_market` and `gold_market_flow` skip that day per city; `gold_new_offers_by_district` and `gold_offers_with_break` don't filter it, so that day has to be ignored when interpreting them. `gold_recommended_offers` doesn't cut it either: if a new city's districts are added to `recommended_districts` **before** its first run, the first notification for that city will be a dump of matching listings from the whole market (up to the `LIMIT`), not new ones. Safe order: first the city in `CITIES`, districts after the first run (as with Sosnowiec).
- **Mysłowice without districts:** Otodom doesn't provide a `district` level for listings from Mysłowice in `location.reverseGeocoding.locations`, and `parse_listing_item` skips listings without a district (`logger.warning`). The first run (2026-11-21) therefore fetched 5 pages for Mysłowice and saved no listings; the pipeline went green, and the gap showed up only when comparing listing counts per city (the sanity check is global, so a small city with zero doesn't trigger it). The city was removed from `CITIES` (2026-11-22). Rejected alternative: `dzielnica = miasto` when the district is missing, because it would change the behaviour for all cities (listings without a district from Katowice, skipped today, would enter as district "Katowice") and mix the city median with district medians.
- **The `accepted_range` test threshold on `cena` is absolute** (`error_if: ">30"`, raised from 20 when cities were added, 2026-11-22): the number of out-of-range listings grows with the number of listings, so it may need raising again with more cities. A percentage threshold would be better, as in `null_percent_below`.
- Until 2026-10-18 the scraper stopped at the first page without new IDs (around page 35-43). The first full run (2026-10-20) showed that this stop lost little: 2184 unique listings were fetched from 80 results pages (previously about 2000-2300), and pages 41-80 contained about 600 articles in total, from about page 65 just 1-3 each. The SCD2 history before that date therefore has false "disappearances" of listings from the last pages, and a gap analysis (2026-10-29) showed they aren't isolated. **Incident 2026-10-06 to 10-09:** the runs of 10-06, 10-08 and 10-09 collected about 1630-1660 listings each instead of about 2000 (bronze), so on 10-06 the snapshot closed about 211 listings that only came back on 10-10 (a 4-day gap). The 10-07 run had a normal listing count (2033), but only 8 of those 211: shifting results and the early stop meant that even a "full" run collected a different set of listings. The row count is therefore not a measure of completeness. Airflow logs from that period have already been deleted (retention); the cause was established from bronze. Scale over the whole history (until 2026-10-29): 2549 gaps in 1088 listings, more than half (1058) lasting 1 day (a listing lost in a single run), and the unusual "bump" at 4 days (300 gaps against 180 at 3 days) is exactly this incident. Models computing durations on the history must treat short gaps as continuity (e.g. `gold_time_on_market` computes `max - min`, and `gold_offers_with_break` stitches gaps of up to `gap_max_days` = 4 days into one island).
- Otodom sometimes returns pages with only a few listings instead of about 60 in the middle of the results (confirmed in a browser on 2026-10-19; the HTML and `__NEXT_DATA__` have the same number of listings then). These pages stopped the old "no new IDs" heuristic and a short-lived version that retried "thin" pages (10-18 to 10-19). The scraper accepts them normally; completeness is assessed by the `totalItems` log, and the hard protection against an incomplete snapshot is the listing volume sanity check.
- Until 2026-10-22 an HTML list of listings went through XCom (about 18 kB per `<article>`, about 48 MB per run). Since the switch to JSON, slimmed-down listings go through (a few fields per listing).
- **Phantom listing keys (old HTML parser, until 2026-10-22).** The HTML parser (`get_apartment_id`) took the ID from the first link in a listing card, and in some cards that link leads elsewhere: to a developer investment (numeric ID, 7-8 characters, e.g. `11570394`) or to a "promoted" listing (`/hpr/...`, 6 characters, e.g. `9P5lkd`). Such a row has another listing's data under someone else's key: under a single investment ID different units appear day to day, which in silver looks like frequent price changes (e.g. `11570394`: 10 versions, four different apartments), and an `/hpr/` phantom duplicates an existing listing. Scale: 19 of about 3400 keys in bronze (as of 2026-10-21; all valid keys have 5 characters). The rows stay in history (silver is a record of what was collected); new ones are detected by the `LENGTH(bk) = 5` test on staging, the cause was removed by the switch to the `__NEXT_DATA__` JSON (every listing has its own `slug` there), and reports on price history must skip these keys. Since the switch to JSON (2026-10-22) no new phantoms should appear; the test should report 0 rows.
- `totalItems` from Otodom's pagination (about 5700) counts more broadly than the apartments fetched by the scraper (about 2200; probably including investments and their units), so the percentage in the completeness log doesn't mean the share of missing listings. What is watched is its stability between runs (2026-10-20: 37.97%).
- Data from runs later stopped by the sanity check also ends up in `apartments_bronze` (e.g. 150 listings from 2026-10-17). It lowers the 7-day average used by the sanity check (2026-10-20: an average of 1659 with about 2200 listings per day).
- Several runs with the same `ds`: if a listing changes between them, the snapshot creates a zero-length version (`dbt_valid_from = dbt_valid_to`), invisible in "state on a day" queries. Such a version has the same `dbt_scd_id` as the next one, so on the listing's next change dbt will update `dbt_valid_to` in both rows. Avoid multiple runs on the same day; any zero-length versions can be removed as in migration 002.
- `apartments_silver_legacy` and the `*_backup_*` copies are to be removed after a period of stable dbt operation.
- `clean_street` removes only the `ul.` prefix; avenues (`al.`), squares (`pl.`) and estates (`os.`) keep their prefix, so the same street can appear in two variants if Otodom spells it inconsistently.
- The `"Brak danych"` text is written in `parse_listing_item` and recognised in `clean_floor` (the same literal in two modules). Planned: a shared constant.
- Developer investment listings (ranges like "40-65 m²", "2-4 rooms") are rejected in staging; they need a different scraping approach. Planned: fetching them from a separate source (primary market) as an exercise in integrating data from multiple sources.
- Further gold reports: longest-listed listings; price changes are in `gold_price_changes` (a report/chart on them is still to do).

## Roadmap

The project runs locally (Docker Compose); the next project, built from scratch in the cloud (Azure), will be a separate repository.

**Stage 1: quality and CI**
- [ ] Type annotations in `notifications.py` and `parsing.py`, then `disallow_untyped_defs` in `mypy.ini`.
- [ ] mypy for the DAG file (in the `dag-import` CI job, which has Airflow installed).
- [ ] dbt in CI: `dbt parse` (without a real database), possibly sqlfluff.
- [ ] Quality report: a warning when a dbt artifact is stale (`metadata.generated_at` in `run_results.json`).
- [ ] Quality report: no repeated links; `get_pandas_df` via a SQLAlchemy engine (removes the pandas `UserWarning`).
- [ ] Docker image build in CI.

**Stage 2: technical debt** (details in "Known limitations and plans")
- [ ] `load_data`: inserting by key name instead of order.
- [ ] A shared constant for `"Brak danych"`.
- [ ] `clean_street`: `al.`, `pl.`, `os.` prefixes.
- [x] Pagination from the `__NEXT_DATA__` JSON (`totalPages`) instead of the "no new IDs" heuristic.
- [ ] A better scraping completeness measure (e.g. number of `FLAT` listings in `__NEXT_DATA__` vs fetched listings) and a threshold after collecting data from several nights.
- [x] Parsing listings from the `__NEXT_DATA__` JSON instead of HTML (2026-10-22).
- [x] Removal of the HTML parser after four stable nights (2026-10-26).
- [ ] When upgrading to Airflow 3: `schedule_interval` → `schedule`.
- [ ] Removal of `apartments_silver_legacy` and the `*_backup_*` copies (after about a month of stable dbt, mid-November 2026).

**Stage 3: visible results**
- [x] Gold model: listing price changes on the SCD2 history (`gold_price_changes`, 2026-10-23).
- [x] Gold model: median price per m² per district and day (`gold_median_price_by_district`, 2026-10-27).
- [x] Gold model: median time on market per district (`gold_time_on_market`, 2026-10-28).
- [x] Gold model: listing periods, gaps and islands (`gold_offers_with_break`, 2026-11-02).
- [x] Gold model: daily listing flow, entries/exits and net (`gold_market_flow`, 2026-11-21).
- [ ] `gold_market_flow`: skipping disappearances from the last `gap_max_days` days and a calendar for days without events.
- [ ] dbt: a separate development target/schema (`dev`), to test models without rebuilding the production views.
- [ ] Dead man's switch: an external monitor (e.g. healthchecks.io) that alerts when the nightly run didn't happen at all.
- [ ] `gold_time_on_market`: a listing closed only after an absence longer than `gap_max_days` (today a listing lost in the last run counts as closed).
- [x] Streamlit dashboard on the gold layer: new listings per district (2026-10-27).
- [x] Dashboard: median price per m² chart over time (2026-10-28).
- [x] Dashboard: screenshot in the README (2026-11-29).

**Stage 4: extensions (optional)**
- [ ] The primary market as a second data source (some developer listings already come in through search results, see "Known data characteristics").
- [x] More cities: Sosnowiec (2026-11-13), Chorzów, Ruda Śląska, Siemianowice Śląskie (2026-11-21); Mysłowice added and withdrawn (2026-11-22, no districts, see "Known limitations").
- [x] Business duplicates: exploration (`dbt/analyses/price_changes_duplicates.sql`, 2026-11-03); decision: no deduplication, described in "Known data characteristics".
- [ ] Detecting "bargains": listings cheaper than their district, area and floor would suggest.

**Definition of Done**
- [ ] 3-4 weeks of nightly runs without manual intervention.
- [x] A fresh `git clone` + README → a working pipeline in under 30 minutes (verified on another computer, November 2026).
- [x] Results visible in the README (dashboard screenshot).
