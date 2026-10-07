UPDATE apartments_silver s
    SET valid_to = %(data)s
    WHERE s.valid_to = '9999-12-31'
        AND NOT EXISTS (
        SELECT 1
        FROM stg_apartments st
        WHERE st.bk = s.bk
            AND st.cena IS NOT DISTINCT FROM s.cena
            AND st.tytul IS NOT DISTINCT FROM s.tytul
            AND st.pokoje IS NOT DISTINCT FROM s.pokoje
            AND st.powierzchnia IS NOT DISTINCT FROM s.powierzchnia
            AND st.ulica IS NOT DISTINCT FROM s.ulica
            AND st.dzielnica IS NOT DISTINCT FROM s.dzielnica
            AND st.miasto IS NOT DISTINCT FROM s.miasto
            AND st.piętro IS NOT DISTINCT FROM s.piętro );