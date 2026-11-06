-- Oferty z szablonowym tytułem ("N-pokojowe mieszkanie Nm2 + balkon Bezpośrednio")
-- vs. nieokrągła cena (nie kończy się na 000). Tabela 2×2, procent w obrębie grupy szablonu.
-- Jak czytać: jeśli oba sygnały wskazują to samo zjawisko, grupa z szablonem ma wyraźnie
-- więcej nieokrągłych cen niż grupa bez szablonu.
-- Wynik (06.11.2026, 2177 aktualnych ofert): z szablonem 338 ofert, 82,8% nieokrągłych,
-- 7,4% bez ceny; bez szablonu 31,1% nieokrągłych.
-- Ograniczenia: to proxy, nie etykieta. Hipoteza "szablon = rynek pierwotny" obalona
-- na próbce (0/5 ofert z szablonem i nieokrągłą ceną ma "pierwotny" w polu Rynek na Otodom).
-- Prawdopodobnie jeden duży sprzedawca z systemem do ogłoszeń (niezweryfikowane).
with aktualne as (
 select * from {{ ref('apartments_silver') }}
  where length(bk) = 5
  and dbt_valid_to = '9999-12-31'
),
flagi as (
  select *,
  tytul ~* '^\d+-pokojow[ey] (mieszkanie|apartament inwestycyjny|lokal) \d+m2' as czy_szablon,
  cena % 1000 <> 0 as czy_cena_nieokragla
  from aktualne
)
select czy_szablon,
      czy_cena_nieokragla,
      count(*) as liczba,
      round(100.0 * count(*) / sum(count(*)) over (partition by czy_szablon), 2) as procent_w_grupie
from flagi
group by czy_szablon, czy_cena_nieokragla
order by czy_szablon, czy_cena_nieokragla
