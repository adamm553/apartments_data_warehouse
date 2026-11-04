-- Model sprwdzający artefakty w snapshocie
-- Sprawdzane są zmiany wszystkich kolumn względem poprzedniego dbt_valit_to.
with lag_val as (
select bk,
  cena,
  lag(cena) over w as pop_cena,
  tytul,
  lag(tytul) over w as pop_tytul,
  pokoje,
  lag(pokoje) over w as pop_pokoj,
  powierzchnia,
  lag(powierzchnia) over w as pop_pow,
  ulica,
  lag(ulica) over w as pop_ul,
  dzielnica,
  lag(dzielnica) over w as pop_dziel,
  miasto,
  lag(miasto) over w as pop_miasto,
  piętro,
  lag(piętro) over w as pop_pietro,
  dbt_valid_from,
  dbt_valid_to,
  lag(dbt_valid_to) over w as pop_valid_to
from {{ ref('apartments_silver') }}
where length(bk) = 5
window w as (partition by bk order by dbt_valid_from, dbt_valid_to)
),
flags as (
  select bk,
  dbt_valid_from,
  case when cena is distinct from pop_cena then 1 else 0 end as cena_zmieniona,
  case when tytul is distinct from pop_tytul then 1 else 0 end as tytul_zmieniony,
  case when pokoje is distinct from pop_pokoj then 1 else 0 end pokoje_zmienione,
  case when powierzchnia is distinct from pop_pow then 1 else 0 end pow_zmieniona,
  case when ulica is distinct from pop_ul then 1 else 0 end as ul_zmiemiona,
  case when dzielnica is distinct from pop_dziel then 1 else 0 end as dziel_zmieniona,
  case when miasto is distinct from pop_miasto then 1 else 0 end as miasto_zmienione,
  case when piętro is distinct from pop_pietro then 1 else 0 end as pietro_zmienione,
  case when dbt_valid_from = pop_valid_to then 1 else 0 end as styka_sie
  from lag_val
where pop_valid_to is not null
),
zmiana as (
select bk,
  greatest(cena_zmieniona, tytul_zmieniony, pokoje_zmienione,pow_zmieniona, ul_zmiemiona, dziel_zmieniona, miasto_zmienione, pietro_zmienione) as jakakolwiek_zmiana,
  styka_sie,
  dbt_valid_from
from flags
)
select dbt_valid_from,
  sum(jakakolwiek_zmiana) as suma_zmian,
  sum(styka_sie) suma_styków,
  count(*) filter (where jakakolwiek_zmiana = 0 and styka_sie = 1) as artefakty
  from zmiana
  group by dbt_valid_from
  order by dbt_valid_from
