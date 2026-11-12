WITH pierw AS (
SELECT bk, min(dbt_valid_from::date) AS najst_data
FROM {{ ref('apartments_silver') }}
GROUP BY bk)

SELECT t.miasto, t.dzielnica, p.najst_data, count(*) AS liczba_ofert
FROM pierw p
INNER JOIN {{ ref('apartments_silver') }} t
ON p.bk = t.bk AND t.dbt_valid_from::date = p.najst_data
GROUP BY t.miasto, t.dzielnica, p.najst_data
