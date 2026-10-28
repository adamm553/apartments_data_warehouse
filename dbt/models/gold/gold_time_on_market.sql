with czas_wiszenia_oferty as (select
  bk,
  max(dzielnica) as dzielnica,
  max(miasto) as miasto,
  max(dbt_valid_to)::date - min(dbt_valid_from)::date as czas_wiszenia_oferty
from {{ ref('apartments_silver') }}
group by bk
  having max(dbt_valid_to)::date != '9999-12-31'
  and min(dbt_valid_from)::date != (select min(dbt_valid_from)::date from {{ ref('apartments_silver') }})
)
select miasto,
  dzielnica,
  percentile_cont(0.5) within group (order by czas_wiszenia_oferty) as mediana_wiszenia_ofert,
  count(*) as liczba_ofert
from czas_wiszenia_oferty
where length(bk) = 5
group by miasto, dzielnica
having count(*) >= {{ var('time_on_market_min_offers') }}
