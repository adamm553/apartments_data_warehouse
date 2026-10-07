CREATE TABLE IF NOT EXISTS apartments_silver (
    id SERIAL PRIMARY KEY,
    BK varchar,
    tytul varchar,
    cena integer,
    pokoje integer,
    powierzchnia double precision,
    ulica varchar,
    dzielnica varchar,
    miasto varchar,
    piętro integer,
    valid_from date,
    valid_to date,
    UNIQUE(BK, valid_to)    
);