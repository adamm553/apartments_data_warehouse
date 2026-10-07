CREATE OR REPLACE VIEW gold_recommended_offers AS 
    WITH pierw AS (
    SELECT bk, min(valid_from) AS najst_data
    FROM apartments_silver
    GROUP BY bk)

    SELECT p.bk, ap.tytul, ap.cena, ap.powierzchnia, ap.dzielnica, p.najst_data as pierwsza_data_dodania FROM pierw p
    inner join apartments_silver ap on p.bk = ap.bk
    where ap.valid_from = p.najst_data 
    and ap.valid_to = '9999-12-31'
    and ap.cena between 350000 and 450000
    and ap.pokoje = 3
    and ap.powierzchnia between 40 and 55
    and ap.dzielnica in ('Dąb', 'Osiedle Witosa', 'Giszowiec', 'Osiedle Tysiąclecia', 'Ligota-Panewniki', 'Koszutka', 'Osiedle Paderewskiego-Muchowiec', 'Wełnowiec-Józefowiec', 'Piotrowice-Ochojec', 'Załęska Hałda-Brynów');