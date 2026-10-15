-- Plik służy do migracji danych ze zwykłej tabeli apartments_silver do snapshota apartments_silver_dbt. Snapshot utworzony został dnia 08.10.2026. 
-- Pomijane są wersje o zerowej długości (valid_from = valid_to), powstałe przy
-- ponownym uruchomieniu DAG-a tego samego dnia. Przedział [d, d) nie obejmuje
-- żadnego dnia, więc te wersje nie są widoczne w zapytaniach o stan na dany dzień.
begin;
truncate apartments_silver_dbt;
insert into apartments_silver_dbt (bk, tytul, cena, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro, dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to)
  select bk, tytul, cena, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro, md5(
  coalesce(cast(bk as varchar), '') || '|' ||
  coalesce(cast(valid_from::timestamp as varchar), '')
), valid_from::timestamp, valid_from::timestamp, valid_to::timestamp   
from apartments_silver
where valid_from < valid_to;

select 
    (select count(*) from apartments_silver where valid_from < valid_to) as oczekiwane_wiersze,
    (select count(*) from apartments_silver_dbt) as snapshot_wiersze,
    (select count(*) from apartments_silver where valid_from >= valid_to) as pominiete,
    (select count(*) from apartments_silver where valid_to = '9999-12-31') as silver_aktualne,
    (select count(*) from apartments_silver_dbt where dbt_valid_to = '9999-12-31') as snapshot_aktualne,
    (select count(distinct dbt_scd_id) from apartments_silver_dbt) as unikalne_scd_id
    ;

-- commit;