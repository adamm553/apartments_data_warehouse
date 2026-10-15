-- Przełączenie z ręcznego SCD2 na snapshot dbt (2026-10-15).
-- Powód: tryb równoległy wykazał, że ręczne SCD2 gubi zmiany przy kilku runach z tym samym ds
-- (UniqueViolation na (bk, valid_to)), a snapshot dbt zapisuje je poprawnie.
-- Wymaga wstrzymanego DAG-a. Po tej migracji modele dbt muszą odwoływać się do snapshotu 'apartments_silver'.
begin;

alter table apartments_silver rename to apartments_silver_legacy;
alter table apartments_silver_dbt rename to apartments_silver;
alter table apartments_silver_backup_20261015 rename to apartments_silver_legacy_backup_20261015;

drop MATERIALIZED view if exists gold_new_offers_by_district;
drop view if exists gold_recommended_offers;
drop view if exists gold_new_offers_by_district_dbt;
drop view if exists gold_recommended_offers_dbt;

select table_name, table_type
from information_schema.tables 
where table_schema = 'public'
  and (table_name like 'apartments_silver%' or table_name like 'gold%')
order by table_name;

select count(dbt_valid_from) from apartments_silver; 
