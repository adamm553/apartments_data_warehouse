with wersje as (
  select
      bk,
      tytul,
      miasto,
      dzielnica,
      dbt_valid_from as data_zmiany,
      cena,
      lag(cena) over (partition by bk order by dbt_valid_from, dbt_valid_to) as poprzednia_cena
  from {{ ref("apartments_silver") }}
  where length(bk) = 5
),
zmiany as (
  select
      *,
      cena - poprzednia_cena as roznica_cen,
      round((100.0 * (cena - poprzednia_cena) / nullif(poprzednia_cena, 0))::NUMERIC, 2) as roznica_cen_procentowo
  from wersje
  where poprzednia_cena is not null
    and cena is distinct from poprzednia_cena
)

select * from zmiany
where cena is not null
