"""Dashboard Streamlit na warstwie gold. Uruchomienie: streamlit run dashboard/app.py

Logika przygotowania danych jest w `data_prep.py` (bez Streamlita, pokryta testami);
tu zostaje tylko połączenie z bazą, widgety i wykresy.
"""

import streamlit as st
from data_prep import new_offers_last_days

st.set_page_config(page_title="Mieszkania Katowice", layout="wide")
st.title("Mieszkania w Katowicach")

# Dane logowania z dashboard/.streamlit/secrets.toml (rola tylko do odczytu).
conn = st.connection("neon", type="sql")
# ttl: wynik zapytania jest cache'owany przez godzinę; dane w gold zmieniają się raz na dobę.
new_offers = conn.query("select * from gold_new_offers_by_district", ttl=3600)

st.header("Nowe oferty per dzielnica")

days = st.slider("Oferty w ostatnich dniach", min_value=1, max_value=30, value=7)
offers = new_offers_last_days(new_offers, days=days)
st.bar_chart(data=offers, x="dzielnica", y="liczba_ofert", sort="-liczba_ofert")
