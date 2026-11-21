with miasta as (
  select bk,
         max(miasto) as miasto,
         max(dzielnica) as dzielnica
  from {{ ref('apartments_silver') }}
  group by bk
),
start_miasta as (
  select miasto,
         min(dbt_valid_from)::date as start_miasta
  from {{ ref('apartments_silver') }}
  group by miasto
),
nowe as (
  select m.miasto, m.dzielnica, w.poczatek_wyspy as dzien, count(*) as nowe
  from {{ ref('gold_offers_with_break') }} w
  join miasta m on m.bk = w.bk
  join start_miasta s on s.miasto = m.miasto
  where w.poczatek_wyspy != s.start_miasta
  group by m.miasto, m.dzielnica, w.poczatek_wyspy
),
znikniete as (
  select m.miasto, m.dzielnica, w.koniec_wyspy as dzien, count(*) as znikniete
  from {{ ref('gold_offers_with_break') }} w
  join miasta m on m.bk = w.bk
  where not w.czy_aktywna
  group by m.miasto, m.dzielnica, w.koniec_wyspy
)
select coalesce(n.miasto, z.miasto)       as miasto,
       coalesce(n.dzielnica, z.dzielnica) as dzielnica,
       coalesce(n.dzien, z.dzien)         as dzien,
       coalesce(n.nowe, 0)                as nowe,
       coalesce(z.znikniete, 0)           as znikniete,
       coalesce(n.nowe, 0) - coalesce(z.znikniete, 0) as saldo
from nowe n
full outer join znikniete z
  on  n.miasto    = z.miasto
  and n.dzielnica = z.dzielnica
  and n.dzien     = z.dzien
