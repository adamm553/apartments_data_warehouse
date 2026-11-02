-- Gaps and islands: wersje oferty z SCD2 sklejane w okresy wystawienia ("wyspy").
-- Nowa wyspa zaczyna się, gdy oferta wraca po przerwie dłuższej niż gap_max_days.
with wersje as (
  select
    bk,
    dbt_valid_from,
    dbt_valid_to,
    -- Najdalszy koniec spośród WSZYSTKICH wcześniejszych wersji (bez bieżącej).
    -- Nie lag(): przy dwóch wersjach z tym samym dbt_valid_from kolejność jest
    -- niedeterministyczna i lag mógłby wziąć krótszą z nich (np. bk 4Abhw).
    max(dbt_valid_to) over (
      partition by bk
      order by dbt_valid_from
      rows between unbounded preceding and 1 preceding
    ) as najdalszy_koniec_wczesniej
  from {{ ref('apartments_silver') }}
  where length(bk) = 5
),

flagi as (
  select
    *,
    case
      when najdalszy_koniec_wczesniej is null then 1
      when dbt_valid_from::date - najdalszy_koniec_wczesniej::date > {{ var('gap_max_days') }} then 1
      else 0
    end as nowa_wyspa
  from wersje
),

wyspy as (
  select
    *,
    -- Suma narastająca flag = numer wyspy w obrębie oferty.
    sum(nowa_wyspa) over (partition by bk order by dbt_valid_from) as numer_wyspy
  from flagi
),

wyspy_zwiniete as (
  select
    bk,
    numer_wyspy,
    min(dbt_valid_from)::date as poczatek_wyspy,
    max(dbt_valid_to)::date as koniec_wyspy
  from wyspy
  group by bk, numer_wyspy
),

przerwy as (
  select
    *,
    -- Wyspy się nie nakładają (z konstrukcji), więc tu lag jest bezpieczny.
    poczatek_wyspy - lag(koniec_wyspy) over (partition by bk order by poczatek_wyspy) as przerwa
  from wyspy_zwiniete
)

select
  bk,
  numer_wyspy,
  poczatek_wyspy,
  -- 9999-12-31 to wartownik snapshotu ("nadal aktywna"); w gold zamieniony na NULL,
  -- żeby avg()/percentile_cont() nie liczyły tysięcy lat.
  nullif(koniec_wyspy, '9999-12-31'::date) as koniec_wyspy,
  nullif(koniec_wyspy, '9999-12-31'::date) - poczatek_wyspy as dlugosc_wyspy,
  przerwa,
  koniec_wyspy = '9999-12-31'::date as czy_aktywna
from przerwy
