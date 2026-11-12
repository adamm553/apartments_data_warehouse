with dni as (
select generate_series((select min(dbt_valid_from)::date from {{ ref('apartments_silver') }}),
 (select max(dbt_valid_from)::date from {{ ref('apartments_silver') }}), interval '1 day')::date as dzien)

select d.dzien,
  s.miasto,
  s.dzielnica,
  count(*) as liczba_ofert,
  round(percentile_cont(0.5) within group
  (order by s.cena / nullif(s.powierzchnia, 0))) as mediana_ceny_m2
from {{ ref('apartments_silver') }} s
inner join dni d
on s.dbt_valid_from <= d.dzien
  and s.dbt_valid_to   >  d.dzien
where length(s.bk) = 5
group by s.miasto, s.dzielnica, d.dzien
  having count(*) >= {{ var('median_min_offers') }}
