-- Plik słuzy do migracji danych w dniu 15.10. 
-- Usuwa on zerowe rekordy, czyli takie, gdzie
-- data otwarcia i data zamknięcia są takie same.
begin;
delete from apartments_silver_dbt where dbt_valid_to = dbt_valid_from;

select 
  (select count(*) from apartments_silver_dbt where dbt_valid_to = dbt_valid_from) as zerowe,
  (select count(*) from apartments_silver_dbt) as wiersze,
  (select count(distinct dbt_scd_id) from apartments_silver_dbt) as unikalne_scd_id,
  (select count(*) from apartments_silver_dbt where dbt_valid_to = '9999-12-31') as aktualne;


-- COMMIT;