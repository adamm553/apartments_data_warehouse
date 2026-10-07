CREATE MATERIALIZED VIEW IF NOT EXISTS gold_new_offers_by_district AS 
    WITH pierw AS (
    SELECT bk, min(valid_from) AS najst_data
    FROM apartments_silver
    GROUP BY bk)

    SELECT t.dzielnica, p.najst_data, count(*) AS liczba_ofert 
    FROM pierw p
    INNER JOIN apartments_silver t 
    ON p.bk = t.bk AND t.valid_from = p.najst_data
    GROUP BY t.dzielnica, p.najst_data;