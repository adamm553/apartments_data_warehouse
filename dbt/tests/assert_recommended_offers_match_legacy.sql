(
  select 'tylko_stary' as skad, *
  from {{ source('otodom', 'gold_recommended_offers') }}
  except 
  select 'tylko_stary', *
  from {{ ref('gold_recommended_offers_dbt') }}
)
union all 
(
  select 'tylko_nowy' as skad, *
  from {{ ref('gold_recommended_offers_dbt') }}
  except 
  select 'tylko_nowy', *
  from {{ source('otodom', 'gold_recommended_offers') }}
)
