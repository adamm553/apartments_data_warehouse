WITH pierw AS (
SELECT bk, min(dbt_valid_from::date) AS najst_data
FROM {{ ref('apartments_silver_dbt') }}
GROUP BY bk)

SELECT t.dzielnica, p.najst_data, count(*) AS liczba_ofert 
FROM pierw p
INNER JOIN {{ ref('apartments_silver_dbt') }} t
ON p.bk = t.bk AND t.dbt_valid_from::date = p.najst_data
GROUP BY t.dzielnica, p.najst_data

