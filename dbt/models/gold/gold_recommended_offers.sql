WITH pierw AS (
SELECT bk, min(dbt_valid_from::date) AS najst_data
FROM {{ ref('apartments_silver') }}
GROUP BY bk)

SELECT p.bk, ap.tytul, ap.cena, ap.powierzchnia, ap.miasto, ap.dzielnica, p.najst_data as pierwsza_data_dodania FROM pierw p
inner join {{ ref('apartments_silver') }} ap on p.bk = ap.bk
where ap.dbt_valid_from::date = p.najst_data
and ap.dbt_valid_to = '9999-12-31'
and ap.cena between {{ var('recommended_min_price') }} and {{ var('recommended_max_price') }}
and ap.pokoje = {{ var('recommended_rooms') }}
and ap.powierzchnia between {{ var('recommended_min_area') }} and {{ var('recommended_max_area') }}
and (ap.miasto, ap.dzielnica) in (
    {%- set pary = [] %}
    {%- for miasto, dzielnice in var('recommended_districts').items() %}
        {%- for dzielnica in dzielnice %}
            {%- do pary.append("('" ~ miasto ~ "', '" ~ dzielnica ~ "')") %}
        {%- endfor %}
    {%- endfor %}
    {{ pary | join(',\n    ')}}
)
