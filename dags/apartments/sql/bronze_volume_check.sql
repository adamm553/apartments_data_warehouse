select
(select count(*)
from apartments_bronze
where data_dodania = %(data)s::date) as dzis,
(select round(avg(liczba))::float from (
select data_dodania, count(*) as liczba
from apartments_bronze
where data_dodania >= %(data)s::date - 7
and data_dodania < %(data)s::date
group by data_dodania)) as srednia7dni
