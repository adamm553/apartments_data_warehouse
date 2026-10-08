-- Przykładowy test singular unique
select bk, count(*) as liczba_wersji
from {{ ref('apartments_silver_dbt') }}
where dbt_valid_to = '9999-12-31'
group by bk
having count(*) > 1