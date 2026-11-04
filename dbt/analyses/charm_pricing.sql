--Sprawdza rozkład tzw. cen psychologicznych.
--Przykład: cena 399000 zamiast 401000
select floor(cena / 1000)::int % 10 as koncowa,
      count(*) as liczba,
      round(100.0 * count(*) / sum(count(*)) over (), 2) as procent
from {{ ref('apartments_silver') }}
where dbt_valid_to = '9999-12-31'
and length(bk) = 5
and cena is not null
group by koncowa
order by liczba desc
