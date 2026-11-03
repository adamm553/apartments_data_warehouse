-- Analiza sprawdza potencjalne duplikaty ofert z różnymi bk.
-- Wartości warto sprawdzić ręcznie, żeby potwierdzić hipotezę.
-- Przykładowe pary: 4Bx91 / 4BxbR, 4DuJn / 4DuZB
select a.bk as bk_a,
       b.bk as bk_b,
       a.data_zmiany,
       a.poprzednia_cena,
       a.cena,
       a.dzielnica as dzielnica_a,
       b.dzielnica as dzielnica_b
from {{ ref('gold_price_changes') }} a
inner join {{ ref('gold_price_changes') }} b
  on a.poprzednia_cena = b.poprzednia_cena
  and a.data_zmiany = b.data_zmiany
  and a.cena = b.cena
  and a.bk < b.bk;
