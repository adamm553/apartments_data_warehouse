CREATE TABLE IF NOT EXISTS apartments_bronze (
    id serial primary key,
    BK varchar,
    tytul varchar,
    cena varchar,
    pokoje varchar,
    powierzchnia varchar,
    ulica varchar,
    dzielnica varchar,
    miasto varchar,
    piętro varchar,
    data_dodania timestamp,
    UNIQUE(BK, data_dodania)
);
