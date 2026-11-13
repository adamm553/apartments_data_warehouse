-- Pierwszy dzień danych per miasto: oferty z tego dnia wisiały już wcześniej (left censoring), więc ich czas wiszenia jest nieznany.
-- Pierwszy dzień danych per miasto. Oferty z tego dnia wisiały już wcześniej (left censoring),
-- więc ich prawdziwy czas wiszenia jest nieznany i są pomijane. Per miasto, a nie globalnie:
-- nowe miasto ma później pierwszy dzień niż Katowice, a jego pełny load zaniżyłby medianę.
with start_miasta as (
  select miasto,
        min(dbt_valid_from) as start_miasta
  from {{ ref('apartments_silver') }}
  group by miasto
),
czas_wiszenia_oferty as (select
  bk,
  max(dzielnica) as dzielnica,
  max(miasto) as miasto,
  min(dbt_valid_from) as start_oferty,
  max(dbt_valid_to)::date - min(dbt_valid_from)::date as czas_wiszenia_oferty
from {{ ref('apartments_silver') }}
group by bk
  having max(dbt_valid_to)::date != '9999-12-31'
)
select c.miasto,
  c.dzielnica,
  percentile_cont(0.5) within group (order by czas_wiszenia_oferty) as mediana_wiszenia_ofert,
  count(*) as liczba_ofert
from czas_wiszenia_oferty c
join start_miasta s on c.miasto = s.miasto
where length(bk) = 5
and c.start_oferty::date != s.start_miasta::date
group by c.miasto, c.dzielnica
having count(*) >= {{ var('time_on_market_min_offers') }}
