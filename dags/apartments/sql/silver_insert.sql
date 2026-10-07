INSERT INTO apartments_silver (BK, tytul, cena, pokoje, powierzchnia, ulica, dzielnica, miasto, piętro, valid_from, valid_to)
    SELECT 
        st.BK, st.tytul, st.cena, st.pokoje, st.powierzchnia, st.ulica, st.dzielnica, st.miasto, st.piętro, %(data)s, '9999-12-31'
    FROM stg_apartments st
    WHERE NOT EXISTS (
        SELECT 1 
        FROM apartments_silver s
        WHERE s.bk = st.bk
            AND s.valid_to = '9999-12-31');